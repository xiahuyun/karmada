# Karmada 学习路径：从多集群分发到控制面源码

> 适用版本：Karmada v1.13 / v1.14 及以上（版本差异在文中单独标注）
> 读者：已能熟练使用 Kubernetes，想系统掌握 Karmada 分发模型、多活容灾与实现原理的工程师
> 目录约定：本文是学习路径与演练手册，`manifests/` 下是可执行的 YAML 清单

---

## 0. 开始之前

### 0.1 仓库与版本约定

本文假设当前目录就是 Karmada 源码仓库根目录（包含 `hack/`、`cmd/`、`pkg/`、`artifacts/`）。如果目录是空的，先拉取上游代码：

```bash
git clone --depth 1 https://github.com/karmada-io/karmada.git
```

需要记住两个版本差异，避免照着旧文章找不到文件：

| 内容 | 老版本（旧分支/旧文章常见） | 当前版本（v1.10+ 实测） |
| --- | --- | --- |
| 控制面入口目录 | `cmd/karmada-controller-manager`、`cmd/karmada-scheduler`、`cmd/karmada-agent` | `cmd/controller-manager`、`cmd/scheduler`、`cmd/agent` |
| 故障驱逐参数 | `--failover-eviction-timeout`（默认 5m） | 已由 taint + graceful eviction 机制取代，参数集有调整 |

二进制名字始终是 `karmada-controller-manager`、`karmada-scheduler`、`karmada-agent`，只是源码目录去掉了前缀。用 `ls cmd` 一眼确认。参数以 `karmada-controller-manager --help` 的实际输出为准（见 [3.3](#33-故障驱逐参数怎么读)）。

### 0.2 三个 context，别搞混

`hack/local-up-karmada.sh` 会生成两份 kubeconfig，共四个常用 context：

| context | kubeconfig | 里面是什么 |
| --- | --- | --- |
| `karmada-host` | `~/.kube/karmada.config` | 宿主 kind 集群，控制面 Pod 跑在这里（`karmada-system` 命名空间） |
| `karmada-apiserver` | `~/.kube/karmada.config` | Karmada 自己的 apiserver，`PropagationPolicy`、`ResourceBinding`、`Work`、`Cluster` 都在这里 |
| `member1` / `member2` | `~/.kube/members.config` | push 模式成员集群（Karmada 直接调它们的 apiserver） |
| `member3` | `~/.kube/members.config` | pull 模式成员集群（装了 `karmada-agent`） |

> **最容易踩的坑**：`kubectl --context karmada-host get rb,work -A` 什么也看不到。
> `ResourceBinding`/`Work` 只存在于 Karmada 控制面（`karmada-apiserver`），`karmada-host` 只是"机房"，里面只有控制面 Pod。
> 本文所有观察命令统一用 `--context karmada-apiserver`。

```bash
export KUBECONFIG=$HOME/.kube/karmada.config
kubectl config get-contexts

# 建议的 alias
alias kk='kubectl --context karmada-apiserver'
alias km1='kubectl --context member1'
alias km2='kubectl --context member2'

# 成员集群的 kubeconfig 单独用
export KUBECONFIG=$HOME/.kube/members.config
kubectl --context member1 get nodes
```

### 0.3 学习节奏建议（每个阶段都有可验收的产出）

| 阶段 | 内容 | 验收标准 |
| --- | --- | --- |
| 第 1 天 | 第 1 章心智模型 + 第 2 章基础分发 | 能不看文档说清 PP → RB → Work 的层级和所在 context |
| 第 2 天 | 第 2 章覆盖、副本、亲和、打散、taint | 能解释 `Duplicated` 与 `Divided + Weighted` 的差别并现场演示 |
| 第 3 天 | 第 3 章多活与容灾演练 | 能独立完成一次"成员集群宕机 → 自动迁移 → 恢复回切"并讲清每个阶段的观察点 |
| 第 4 天 | 第 4 章进阶特性 | 能说清 `propagateDeps`、ResourceInterpreter、FederatedHPA 各自解决什么问题 |
| 第 5 天及以后 | 第 5 章源码链路 | 能沿着一条 Deployment YAML 从 detector 追到 execution，并指出每一步的输入输出 |

---

## 1. 心智模型：控制面、成员集群与三个核心对象

### 1.1 控制面在哪里

Karmada 不是"改过的 Kubernetes"，而是**一套独立的小控制面 + 一堆客户端**：

```
                     ┌────────────────── karmada-host（kind 集群，只是宿主）──────────────────┐
                     │  ns: karmada-system                                                    │
                     │  ┌────────────────┐   ┌─────────────┐   ┌───────────────────────────┐  │
  kubectl --context  │  │ karmada-       │   │ karmada-    │   │ karmada-controller-manager │  │
  karmada-apiserver─▶│  │ apiserver      │◀─▶│ etcd        │   │ karmada-scheduler          │  │
  (PP/RB/Work/       │  │ (聚合层+CRD)    │   │ (唯一数据源) │   │ karmada-webhook            │  │
   Cluster/Policy)   │  └───────┬────────┘   └─────────────┘   │ kube-controller-manager    │  │
                     │          │                              └─────────────┬─────────────┘  │
                     └──────────┼────────────────────────────────────────────┼────────────────┘
                                │ push 模式：controller-manager 直接调用成员集群 apiserver
                    ┌───────────▼───────────┐                  ┌─────────────▼─────────────┐
                    │ member1（kind）        │                  │ member2（kind）            │
                    │ 业务 Pod / Service     │                  │ 业务 Pod / Service         │
                    │ karmada-agent 不装      │                  │ karmada-agent 不装          │
                    └───────────────────────┘                  └───────────────────────────┘
                                                     member3（pull 模式）：装了 karmada-agent，
                                                     由 agent 反向拉取 Work 并上报状态
```

先建立四个事实：

1. **数据在 etcd 里**：`PropagationPolicy`、`ResourceBinding`、`Work`、`Cluster` 都是 Karmada apiserver 的 CRD，落地在 `karmada-etcd`。`karmada-host` 的 apiserver 完全不参与业务对象存储。
2. **控制面是"普通 Pod"**：`karmada-apiserver` 是一个以 Pod 形式运行的真实 apiserver；`karmada-controller-manager` / `karmada-scheduler` 是普通 Go 进程，靠 leader election 选主。
3. **成员集群不装 Karmada 控制面**（push 模式）：只有 `kubectl` 用的 kubeconfig，加上 Karmada 为它创建的 ServiceAccount/证书。
4. **pull 模式多一个 `karmada-agent`**：agent 部署在成员集群里，反向 watch 控制面的 Work，把状态写回 Work。

验证一下：

```bash
kubectl --context karmada-host -n karmada-system get pods
# karmada-apiserver-xxx  karmada-etcd-0  karmada-controller-manager-xxx
# karmada-scheduler-xxx  karmada-webhook-xxx  kube-controller-manager-xxx

kubectl --context karmada-apiserver get --raw /version
kubectl --context karmada-apiserver get crd | grep karmada
```

### 1.2 成员集群怎么注册进来

注册的结果是一个 `Cluster` 对象（`cluster.karmada.io/v1alpha1`），关键字段：

| 字段 | 含义 |
| --- | --- |
| `spec.apiEndpoint` | 成员集群 apiserver 地址 |
| `spec.secretRef` | 存放 kubeconfig/证书的 Secret（`namespace/name`） |
| `spec.syncMode` | `Push` 或 `Pull` |
| `spec.taints` | 集群级污点，调度与驱逐的依据 |
| `metadata.labels` | 打 `region` / `zone` / `provider` 等标签，供亲和与打散使用 |
| `status.conditions` | 典型是 `Ready`，NotReady 是容灾链路的起点 |
| `status.nodeSummary` / `resourceSummary` | 容量画像，供调度器打分 |

两种注册方式：

```bash
# push 模式（local-up-karmada.sh 对 member1/member2 做的就是这件事）
karmadactl join member1 \
  --karmada-context=karmada-apiserver \
  --cluster-kubeconfig=$HOME/.kube/members.config \
  --cluster-context=member1

# pull 模式：在成员集群里部署 agent（脚本 hack/deploy-agent-and-estimator.sh）
# 注册后 Cluster 的 spec.syncMode 为 Pull，控制面不再主动连成员集群
```

```bash
kk get cluster
kk get cluster member1 -o yaml | sed -n '/^spec:/,/^status:/p'
```

给集群打标签（后面打散、就近、覆盖都要用）：

```bash
kk label cluster member1 region=cn-north zone=cn-north-a provider=kind --overwrite
kk label cluster member2 region=cn-north zone=cn-north-b provider=kind --overwrite
kk label cluster member3 region=cn-east  zone=cn-east-a  provider=kind --overwrite
```

### 1.3 三个核心对象：策略 → 绑定 → 投递单

```
用户创建                          Karmada 控制面自动生成
┌────────────────────┐  匹配    ┌──────────────────────┐  按集群拆分   ┌────────────────────────┐
│ PropagationPolicy  │─────────▶│ ResourceBinding      │─────────────▶│ Work（每个集群一份）    │
│ （意图：分给谁、怎么分）│         │ （决定 + 账本：哪些集群、│               │ ns: karmada-es-<cluster>│
└────────────────────┘          │  副本怎么分、状态如何）  │               │ spec.workload.manifests│
        │                       └──────────┬───────────┘               └───────────┬────────────┘
        │ OverridePolicy（可选）              │ 状态聚合                              │ 应用到成员集群
        └──────────────────────────────▶     │ ◀────────────────────────────────────┘
                                       资源 status（Deployment 的 replicas 等）
```

- **PropagationPolicy（PP）**：命名空间级；集群级资源用 `ClusterPropagationPolicy`（CPP）。它是"意图声明"，不直接产生任何成员集群上的资源。
- **ResourceBinding（RB）**：每个被策略选中的资源一个（集群级资源对应 `ClusterResourceBinding`），名字固定为 `<资源名>-<kind 小写>`，例如 `demo-web-deployment`。它记录 `spec.clusters[]`（调度结果）、`spec.conflictResolution`、`status.aggregatedStatus[]`（各集群实际状态）、`status.gracefulEvictionTasks[]`（优雅驱逐任务）；策略快照保存在注解 `policy.karmada.io/applied-placement` 中。
- **Work**：**每个"资源 × 目标集群"一份**，放在名为 `karmada-es-<cluster>` 的执行空间命名空间里（例如 `karmada-es-member1`），`spec.workload.manifests` 是最终要 apply 到成员集群的内容（已合并 Override 结果）。Work 名字形如 `<资源名>-<hash>`。

一条命令同时看到三者：

```bash
kk get pp,rb,work -A
kk get rb -A -o yaml | less          # 关注 spec.clusters / status.aggregatedStatus
kk get work -n karmada-es-member1 -o yaml | less
```

成员集群侧资源会带上 Karmada 的"身份证"：

```bash
kubectl --context member1 -n karmada-demo get deploy demo-web -o yaml \
  | grep -E 'karmada.io|work.karmada.io'
# label:       karmada.io/managed: "true"
# annotations: work.karmada.io/name / work.karmada.io/namespace
#              resourcebinding.karmada.io/name / namespace
```

**一句话心智模型**：PP 是"我要什么"，RB 是"我决定了什么、现在到哪一步"，Work 是"给某个集群的投递单"，`karmada-es-*` 是"投递单的收件箱"。

---

## 2. 环境搭建与基础实践

### 2.1 起环境

依赖：Docker（或兼容运行时）、`kind`、`kubectl`、Go（编译 `karmadactl` 和组件）。

```bash
cd <karmada 仓库根>
hack/local-up-karmada.sh
```

脚本做的事（看 `hack/local-up-karmada.sh` 可以逐行对照）：

1. `hack/setup-dev-base.sh`：建 `karmada-host`、`member1`、`member2`、`member3` 四个 kind 集群；
2. `hack/deploy-karmada.sh`：在 `karmada-host` 上拉起控制面（apiserver/etcd/controller-manager/scheduler/webhook/kube-controller-manager）；
3. `karmadactl join`：把 `member1`、`member2` 以 push 模式接入；
4. `hack/deploy-agent-and-estimator.sh`：把 `member3` 以 pull 模式接入（装 `karmada-agent`）；
5. 给每个成员集群装 `metrics-server`（后面 FederatedHPA 要用）；
6. 等待三个成员集群 `Ready`。

```bash
kubectl --context karmada-host -n karmada-system get pods
kk get cluster          # 三个集群都应为 Ready
kk get cluster -o wide
```

清理用 `hack/local-down-karmada.sh`（会删掉四个 kind 集群，慎用）。

### 2.2 实验一：最小分发

先创建业务对象（注意：**对象建在 Karmada 控制面里**，不是某个成员集群）：

```bash
kk apply -f docs/learning-path/manifests/00-namespace.yaml
kk -n karmada-demo apply -f docs/learning-path/manifests/01-deployment.yaml
kk -n karmada-demo get deploy,svc
```

> **实验前必读**：同一个资源在同一时刻只应被一条 PP/CPP 管理。后面每换一个策略，先删掉上一个，否则旧策略仍会认领资源，新策略不生效（表现为"改了 YAML 没反应"）。
> 切换命令统一为 `kk -n karmada-demo delete pp <旧策略名>`。

此时成员集群什么都没有——没有策略，Karmada 不会分发任何东西。加一个最朴素的策略：

```bash
kk -n karmada-demo apply -f docs/learning-path/manifests/10-pp-duplicated.yaml
```

观察链路（每一步都建议 `-o yaml` 看细节）：

```bash
kk -n karmada-demo get pp demo-web-duplicated -o yaml
kk -n karmada-demo get rb -o wide            # 名字：demo-web-deployment / demo-web-service
kk get work -A                              # karmada-es-member1 / karmada-es-member2 各一份
kubectl --context member1 -n karmada-demo get deploy demo-web
kubectl --context member2 -n karmada-demo get deploy demo-web
```

看点：

- RB 的 `spec.clusters` 里两个集群 `weight` 都是 1，`status.aggregatedStatus` 各自报告副本与健康状态。
- Work 的 `status.manifestStatuses` 是成员集群侧的真实反馈，`conditions` 里有 `Applied`。
- Deployment 的 `status.replicas` 会被聚合回控制面（`kk -n karmada-demo get deploy demo-web` 能看到汇总值）。

### 2.3 实验二：OverridePolicy 差异化

给 `member2` 换镜像、加环境变量：

```bash
kk apply -f docs/learning-path/manifests/20-override-member1.yaml
# 注意：该文件按 member1 写的，实验时把 targetCluster 改成 member2 或直接改镜像值
kk -n karmada-demo get overridepolicy
kk get work -n karmada-es-member2 -o yaml | grep -A2 image
```

要点：

- Override **不改变**控制面里的原始 Deployment，只改 Work 里的最终 manifest。
- Work 上会带 `policy.karmada.io/applied-overrides` 注解，记录命中的覆盖项，排查"为什么这个集群配置不对"时先看它。
- `targetCluster` 支持 `clusterNames`、`labelSelector`、`fieldSelector`、`exclude`；集群级覆盖用 `ClusterOverridePolicy`。
- `overriders` 常用两类：`plaintext`（按 JSON Patch 路径替换，最通用）和 `imageOverrider`（专门改镜像仓库/标签）。

### 2.4 实验三：副本切分——Duplicated 与 Divided(+Weighted)

`replicaScheduling` 只有两个维度，别记混：

| 字段 | 取值 | 含义 |
| --- | --- | --- |
| `replicaSchedulingType` | `Duplicated` | 每个选中集群都下发**全量**副本（双活/多活） |
| | `Divided` | 把总副本**切分**到多个集群 |
| `replicaDivisionPreference` | `Aggregated` | 尽量少集群、尽量集中（默认） |
| | `Weighted` | 按权重切分 |
| `weightPreference` | `staticWeightList` / `dynamicWeight` | 静态权重按集群/标签；`dynamicWeight: AvailableReplicas` 按可用资源动态加权 |

> 常见笔误：`Weighted` 不是 `replicaSchedulingType` 的取值，它是 `replicaDivisionPreference`。写成 `replicaSchedulingType: Weighted` 会被 webhook 拒绝。

```bash
kk -n karmada-demo delete pp demo-web-duplicated --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/11-pp-divided-weighted.yaml
kk -n karmada-demo get rb demo-web-deployment -o jsonpath='{.spec.clusters}{"\n"}'
# [{"name":"member1","weight":3},{"name":"member2","weight":1}]
kubectl --context member1 -n karmada-demo get deploy demo-web -o jsonpath='{.spec.replicas}{"\n"}'
kubectl --context member2 -n karmada-demo get deploy demo-web -o jsonpath='{.spec.replicas}{"\n"}'
```

注意：权重是"意向"，调度器还要过一遍过滤/打分与容量约束，`6` 副本按 3:1 可能得到 4/2 或 5/1，不保证严格比例；副本数太少时也无法均分。

### 2.5 实验四：ClusterAffinity 与 SpreadConstraint

```bash
# 只发到 member1（先移走上一个策略）
kk -n karmada-demo delete pp demo-web-divided --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/13-pp-region-affinity.yaml

# 按 zone 打散，要求至少 2 个 zone、最多 2 个 zone
kk -n karmada-demo delete pp demo-web-region-affinity --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/12-pp-spread-zone.yaml
```

`clusterAffinity` 四种表达方式：`clusterNames`、`labelSelector`、`fieldSelector`、`exclude`。

`spreadConstraints` 的关键字段：

| 字段 | 说明 |
| --- | --- |
| `spreadByField` | `cluster` / `region` / `zone` / `provider`，按 Cluster 对象上同名标签分组 |
| `spreadByLabel` | 按任意标签键分组，比 `spreadByField` 更灵活（如 `spreadByLabel: topology.kubernetes.io/zone`） |
| `minGroups` / `maxGroups` | 至少/至多分布在几个组 |

打散依赖集群标签，所以先执行 1.2 节里的 `kk label cluster ...`。如果标签缺失，`minGroups` 无法满足，调度器会退化成"能满足多少算多少"，此时看 RB 的 `status.conditions` 里 `Scheduled` 的 message 最直接。

### 2.6 实验五：taint、toleration 与优雅驱逐

```bash
# 手工给 member2 加污点（Cluster 是 CRD，用 patch 而不是 kubectl taint）
kk get cluster member2 -o yaml > /tmp/member2-backup.yaml
kk patch cluster member2 --type=merge --patch-file docs/learning-path/manifests/30-taint-standby.yaml

# 带 toleration 的策略才能继续调度过去
kk -n karmada-demo apply -f docs/learning-path/manifests/32-pp-hotstandby.yaml

# 移除污点（merge patch 会用空数组清空 spec.taints，controller 会重新补上 not-ready 等系统污点）
kk patch cluster member2 --type=merge --patch-file docs/learning-path/manifests/31-taint-clear.yaml
```

要点：

- 没有对应 toleration 的工作负载会被 `tainttoleration` 插件过滤掉；**已经在运行的不会因为 `NoSchedule` 被驱逐**（这点和 kubelet 的 `NoExecute` 不同）。
- 摘除一个已调度集群时，如果直接把它从 `spec.clusters` 移除，Karmada 不会"立刻删 Work"，而是生成 `gracefulEvictionTasks`，由 `gracefuleviction` 控制器在超时后清理（默认 `--graceful-eviction-timeout=10m`）。观察：

```bash
kk -n karmada-demo get rb demo-web-deployment -o yaml | sed -n '/gracefulEvictionTasks:/,$p'
```

- 真正需要"备而不接"时，taint 只是隔离带，副本是否跑起来由副本策略决定，见 [3.2](#32-容灾热备与故障摘除)。

---

## 3. 多活与容灾（重点模块）

> 这一章的目标不是"配置正确"，而是**能画出时间线、说清每个阶段由谁负责**。建议边做边记观察日志。

### 3.1 多活的四种形态

#### 形态 1：Duplicated 全量双活

```yaml
placement:
  clusterAffinity:
    clusterNames: [member1, member2]
  replicaScheduling:
    replicaSchedulingType: Duplicated    # 两个集群各 6 副本
```

适用：无状态服务、读多写少、能接受"两份都接收流量"。这是最简单的多活，也是容灾演练的基线（宕一个集群，另一个本来就有全量副本）。

#### 形态 2：Divided + Weighted 按权重分配

```yaml
placement:
  replicaScheduling:
    replicaSchedulingType: Divided
    replicaDivisionPreference: Weighted
    weightPreference:
      staticWeightList:
        - targetCluster: {clusterNames: [member1]}
          weight: 3
        - targetCluster: {clusterNames: [member2]}
          weight: 1
```

适用：两地容量不对等（如 IDC 大、云上小），或灰度期按比例放量。`dynamicWeight: AvailableReplicas` 会把权重交给调度器按集群剩余可分配资源计算（依赖集群资源画像，即 `--enable-cluster-resource-modeling`，默认开启）；如果要精确到 Pod 级资源估算，还需要 `karmada-scheduler-estimator` 提供各集群的节点剩余资源。

#### 形态 3：按 zone / region / provider 打散

```yaml
placement:
  clusterAffinity:
    labelSelector:
      matchExpressions:
        - {key: provider, operator: In, values: [kind]}
  spreadConstraints:
    - spreadByField: zone
      minGroups: 2
      maxGroups: 2
    - spreadByField: region
      minGroups: 1
      maxGroups: 2
```

适用：把"同一故障域"的风险拆开。要点：

- `spreadByField` 读的是 **Cluster 对象的标签**，不是节点的拓扑标签；集群标签需要人工维护（或由注册流程注入）。
- 多集群场景下 `zone` 标签通常表示"机房/可用区"，`region` 表示"地域"，`provider` 表示"云厂/资源池"。
- `minGroups` 是硬约束：如果没有足够的分组，调度会失败并在 RB 条件里给出原因，而不是静默降级。

#### 形态 4：按 region 就近调度

Karmada **没有**"距离"模型，就近调度的落地方式是"用标签表达地理位置 + 用亲和/权重表达偏好"：

```yaml
placement:
  clusterAffinity:
    labelSelector:
      matchLabels: {region: cn-north}     # 只落在 cn-north
```

如果还需要"其他 region 只做兜底"，可以叠加 `spreadConstraints` 与权重；真正的"用户就近接入"要靠 DNS/GSLB/Anycast 在流量层解决，Karmada 只负责把副本放到对的 region。

#### 控制面自身的高可用

上面讨论的都是"业务多活"，Karmada 控制面本身也会挂。生产环境至少要满足：

| 组件 | 建议 | 说明 |
| --- | --- | --- |
| `karmada-apiserver` | ≥2 副本 + 前置 LB | 无状态，可水平扩；客户端（controller-manager/scheduler/webhook/karmadactl）走 LB |
| `karmada-etcd` | 3 或 5 副本 | 唯一有状态组件，必须奇数副本、独立磁盘、跨故障域 |
| `karmada-controller-manager` | ≥2 副本 | 默认 `--leader-elect=true`，只有 leader 干活 |
| `karmada-scheduler` | ≥2 副本 | 同上，leader election |
| `karmada-webhook` | ≥2 副本 | 建议配 `failurePolicy` 与副本数，避免单点导致创建对象失败 |
| 宿主集群 | 生产用真实集群或 `karmada-operator` 管理 | `kind` + 单机 etcd 不能用于生产 |

`karmada-operator` 的价值：把上述组件的副本数、etcd 存储、证书轮转、升级收敛成一份 `Karmada` CR，避免手工维护 `artifacts/deploy/*.yaml`。本地可以先用 `hack/local-up-karmada-by-operator.sh` 体验。

### 3.2 容灾：热备与故障摘除

先纠正一个高频误解：

> **taint + toleration 只决定"能不能调度过去"，不决定"要不要跑起来"。**
> 只要策略里有 `Duplicated` 且带 toleration，备集群上的副本就是全量运行的（双活），不是"待命"。

所以"备集群"要按目标分三档，别混用名词：

| 档位 | 做法 | 故障时会发生什么 | RTO |
| --- | --- | --- | --- |
| 双活 | `Duplicated` + 两边都能调度 | 无需切换，流量层摘掉故障集群即可 | 秒级（取决于流量层） |
| 热备 | `Divided` + 备集群小权重（或 Override 把备集群副本调小） | 存活集群副本不足，Karmada 重新调度补齐 | 分钟级（镜像/启动时间） |
| 温备 | Override 把备集群副本设为 0（保留 Deployment/Service 骨架） | 需要先改 Override 把副本拉起来，再摘主集群 | 分钟级 + 人工决策 |

taint 在这里的正确用途是**隔离带**：给备集群打 `dedicated=dr-standby:NoSchedule`，只让"声明了 toleration 的 DR 工作负载"进去，避免其他业务误调度到备集群。

```bash
# 备集群打 taint
kk patch cluster member2 --type=merge --patch-file docs/learning-path/manifests/30-taint-standby.yaml
# 只有带 toleration 的策略能调度到 member2
kk -n karmada-demo apply -f docs/learning-path/manifests/32-pp-hotstandby.yaml
```

如果需要真正的"温备"，再叠加一个 Override 把备集群副本压到 0，故障时改成正常副本：

```bash
kk -n karmada-demo apply -f docs/learning-path/manifests/33-override-standby-zero.yaml
# 故障切换时：
kk -n karmada-demo apply -f docs/learning-path/manifests/34-override-standby-on.yaml
```

#### 故障自动化的完整链路

```
成员集群不可达
   │
   ├─▶ karmada-controller-manager（cluster-status/cluster controller）
   │      Cluster.status.conditions: Ready=False/Unknown
   │      给 Cluster 打 cluster.karmada.io/not-ready（及 unreachable）taint
   │
   ├─▶ taint 管理 / binding controller
   │      RB 中该集群的调度结果变成待驱逐 → status.gracefulEvictionTasks[]
   │      调度器把副本重新分配到存活集群（Divided 场景）
   │
   ├─▶ execution controller
   │      在存活集群 apply/更新 Work；故障集群的 Work 因集群 NotReady 暂停同步
   │
   ├─▶ gracefuleviction controller
   │      超过 graceful-eviction-timeout（默认 10m）后清理旧副本/清理任务
   │
   └─▶ 集群恢复后
          Cluster 变 Ready，taint 移除
          **Karmada 不会自动回切**：需要 karmada-descheduler 再均衡，或手工调整权重/副本
```

### 3.3 故障驱逐参数怎么读

| 参数 | 版本 | 行为 |
| --- | --- | --- |
| `--failover-eviction-timeout` | v1.12 中仍存在，默认 `5m`；较新版本已不见该参数 | 集群 NotReady 超过该时间后，**直接删除**该集群上的调度结果。没有"先建后删"，会出现副本空缺 |
| `--enable-taint-manager` | 当前默认 `true` | 开启基于 taint 的驱逐：集群被 taint 后，驱逐不容忍该 taint 的工作负载 |
| `--graceful-eviction-timeout` | 当前默认 `10m` | 优雅驱逐任务的**兜底清理时限**：副本已在新集群就绪后，旧集群的清理最迟在这个窗口内完成 |
| `--cluster-monitor-grace-period` | 默认 `40s` | 多久没收到成员集群心跳就判定 Unhealthy |
| `--cluster-failure-threshold` | 默认 `30s` | 连续失败多久判定 NotReady |
| `--cluster-success-threshold` | 默认 `30s` | 恢复后持续成功多久判定 Ready |

三点实操结论：

1. **NotReady 到真正迁移是"分钟级"而不是"秒级"**：心跳超时（40s）+ 失败阈值（30s）+ 调度/拉镜像时间。演练时不要盯着 10 秒没动静就以为失效。
2. **新旧机制的最大差别是"是否需要先在新集群就绪"**：旧参数是删除式驱逐，新机制配合 `gracefulEvictionTasks` 做到先建后删，服务连续性更好。
3. **参数在版本间被增删过**（例如较新版本还新增了 `--enable-no-execute-taint-eviction`、`--resource-eviction-rate` 等），升级前务必：

```bash
# 看当前部署实际用了哪些参数、哪个镜像版本
kubectl --context karmada-host -n karmada-system get deploy karmada-controller-manager -o yaml \
  | grep -E 'image:|--'
# 看当前代码支持哪些参数（在仓库根目录执行）
go run ./cmd/controller-manager --help 2>&1 | grep -E 'eviction|taint|cluster-(failure|success|monitor)'
```

### 3.4 演练手册（Runbook）

> 所有演练都在本地 kind 环境完成；生产演练请先在预发环境按同样顺序走一遍。
> 建议开三个窗口：`kk get cluster -w`、`kk get rb -w`、`kk get work -A -w`，再开一个窗口跑 `docker events` 或看 Pod。

#### 演练 0：基线检查

```bash
kk get cluster                       # 3 个 Ready
kk -n karmada-demo get rb -o wide    # 有调度结果
kubectl --context member1 -n karmada-demo get pods
kubectl --context member2 -n karmada-demo get pods
kk -n karmada-demo get deploy demo-web -o jsonpath='{.status.replicas}{"\n"}'
```

记录基线：每个集群的 Pod 数、RB 的 `spec.clusters`、Deployment 汇总副本数。

#### 演练 1：双活验证（Duplicated）

```bash
kk -n karmada-demo delete pp --all --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/10-pp-duplicated.yaml
# 两个集群都应有 6 个 Pod
```

验收：`member1` 和 `member2` 的 Deployment `spec.replicas` 都是 6；RB `spec.clusters` 长度为 2。

#### 演练 2：主集群宕机（推荐 `docker pause`，可逆）

```bash
kind get clusters
docker ps --format '{{.Names}}' | grep member1
# 典型节点容器名：member1-control-plane

docker pause member1-control-plane
date +%T
```

观察时间线（把实际时间填进表里，这是本章最重要的产出）：

| 阶段 | 观察命令 | 预期 | 实测时间 |
| --- | --- | --- | --- |
| 心跳超时 | `kk get cluster member1 -o yaml` | `status.conditions` 出现 `Ready=False`/`Unknown` | |
| 打污点 | 同上，看 `spec.taints` | 出现 `cluster.karmada.io/not-ready` / `unreachable` | |
| 产生驱逐任务 | `kk -n karmada-demo get rb -o yaml` | `status.gracefulEvictionTasks` 出现 member1 | |
| 副本迁移 | `kk -n karmada-demo get rb -o wide` | `spec.clusters` 只剩 member2（Divided 场景） | |
| 存活集群补齐 | `kubectl --context member2 -n karmada-demo get pods` | Pod 数达到期望副本 | |
| 兜底清理 | `kk -n karmada-demo get rb -o yaml` | 10m 后 `gracefulEvictionTasks` 被清空 | |

补充观察：

```bash
# 事件是排查"为什么没迁移"的第一手材料
kk -n karmada-demo get events --sort-by=.lastTimestamp | tail -30
kubectl --context karmada-host -n karmada-system logs deploy/karmada-controller-manager --tail=200 \
  | grep -iE 'member1|not.?ready|evict'
kubectl --context karmada-host -n karmada-system logs deploy/karmada-scheduler --tail=200
```

如果只想验证"apiserver 挂掉"而不是整机不可达，可以在节点容器里停静态 Pod（kubelet 会很快把它拉起来，表现为抖动而非长时间故障）：

```bash
docker exec member1-control-plane crictl ps --name kube-apiserver -q
docker exec member1-control-plane crictl stop <容器ID>
```

#### 演练 3：恢复与回切

```bash
docker unpause member1-control-plane
# 等待 Ready 恢复
kk get cluster member1 -w
```

验收：

1. `Cluster` 恢复 `Ready=True`，系统 taint 被移除；
2. 故障期间迁移到 member2 的副本**不会自动回切**（这是预期行为，不是 bug）；
3. 需要回切时：

```bash
# 方式 A：让 descheduler 再均衡（需先部署 karmada-descheduler）
kk -n karmada-system get deploy | grep descheduler   # 没装就先装，artifacts/deploy/karmada-descheduler.yaml
kk get rb -A -o yaml | grep -i descheduler

# 方式 B：手工触发一次重新调度（最直观）
kk -n karmada-demo annotate pp demo-web-divided --overwrite karmada.io/trigger=$RANDOM
# 或者改一次权重/副本数，让 detector 重新计算

# 方式 C：直接调整权重把流量挪回去（最可控）
kk -n karmada-demo edit pp demo-web-divided
```

#### 演练 4：备集群温备切换

```bash
# 0) 先切到"热备"策略（清掉前面实验的策略，避免多条策略冲突）
kk -n karmada-demo delete pp --all --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/32-pp-hotstandby.yaml

# 1) 备集群打 taint + 副本压 0
kk patch cluster member2 --type=merge --patch-file docs/learning-path/manifests/30-taint-standby.yaml
kk -n karmada-demo apply -f docs/learning-path/manifests/33-override-standby-zero.yaml
kubectl --context member2 -n karmada-demo get deploy demo-web -o jsonpath='{.spec.replicas}{"\n"}'   # 0

# 2) 模拟主集群故障
docker pause member1-control-plane

# 3) 人工决策：拉起备集群副本
kk -n karmada-demo apply -f docs/learning-path/manifests/34-override-standby-on.yaml
kubectl --context member2 -n karmada-demo get pods -w
```

要点：这条路径是"人工决策 + 可控切换"，适合数据库等不能自动双跑的业务；RTO 取决于镜像预热和启动时间。

#### 演练 5：控制面故障演练

```bash
# 杀 scheduler，验证 leader 接管与业务无感
kubectl --context karmada-host -n karmada-system delete pod -l app=karmada-scheduler
kk get rb -A -w

# 杀 controller-manager，验证 leader election
kubectl --context karmada-host -n karmada-system delete pod -l app=karmada-controller-manager
kk get cluster
```

验收：Pod 重建后业务 Work 不丢、RB 状态不长时间停在 `FullyApplied=False`；如果卡住，检查 webhook 是否也一起挂了（`failurePolicy` 会阻塞写操作）。

#### 演练收尾

```bash
docker unpause member1-control-plane 2>/dev/null || true
kk patch cluster member2 --type=merge --patch-file docs/learning-path/manifests/31-taint-clear.yaml
kk -n karmada-demo delete -f docs/learning-path/manifests/33-override-standby-zero.yaml --ignore-not-found
kk get cluster
```

### 3.5 边界：Karmada 只做"调度层灾备"

必须写进方案文档的几句话：

1. **不搬运数据**。Karmada 只分发 Kubernetes API 对象；PV 里的数据、数据库里的数据不会跨集群复制。
2. **有状态服务要额外方案**：
   - 块存储：存储厂商的跨集群/跨区域复制（如 Ceph RBD mirroring、云盘异步复制）；
   - 应用级：Velero 定时备份 + 恢复（RPO 取决于备份间隔），或数据库原生主从/双向复制；
   - 注意 `StatefulSet` 的 PVC/PV 绑定关系，跨集群重建通常需要 `VolumeSnapshot` + 恢复。
3. **流量切换不是 Karmada 的职责**。Service/Ingress/DNS 需要额外组件（多集群 DNS、GSLB、服务网格），Karmada 只保证"副本在对的地方起来"。
4. **控制面自己也要备份**：
   - 定期对 `karmada-etcd` 做快照（`etcdctl snapshot save`，证书路径参考 etcd 部署清单），并异地存放；
   - 备份 `~/.kube/karmada.config`、控制面证书/Secret、`artifacts/` 部署清单与版本号；
   - 恢复演练比备份更重要：至少每季度验证一次"空集群 + 快照 → 控制面恢复"。
5. **明确 RPO/RTO 归属**：调度层切换通常分钟级；数据层 RPO 由备份/复制策略决定，两者不要混在一个承诺里。

---

## 4. 进阶特性

### 4.1 依赖传播（propagateDeps）

Deployment 引用了 ConfigMap/Secret/PVC，只分发 Deployment 会导致成员集群起不来。两种做法：

```yaml
spec:
  propagateDeps: true        # 自动分发被引用的依赖（ConfigMap/Secret/PVC 等）
```

- 自动依赖分发由 `dependenciesdistributor` 负责，适合"依赖跟着工作负载走"的场景；
- 需要精确控制依赖范围时，显式再写一条 PP 选中依赖对象更可控（也便于单独做 Override）。

```bash
kk -n karmada-demo get rb                      # 依赖也会有独立 RB
kk -n karmada-demo get rb -o yaml | grep -A3 'resourcebinding.karmada.io/dependencies'
```

### 4.2 ResourceInterpreter：让 Karmada 读懂自定义资源

Karmada 内置解释器只覆盖原生资源。自定义 CRD（如 `Rollout`、`FlinkDeployment`）需要告诉 Karmada：副本字段在哪、状态怎么读、依赖是什么、镜像字段在哪。两种扩展方式：

- `ResourceInterpreterCustomization`（推荐，声明式，支持 Lua 脚本）；
- `ResourceInterpreterWebhookConfiguration`（外部 webhook，适合已有平台）。

需要实现的能力通常包括：`interpretReplica`、`reviseReplica`、`retain`、`aggregateStatus`、`interpretDependency`、`interpretImage`、`prune`。验证是否生效：

```bash
kk get resourceinterpretercustomization
kk get rb <你的CR>-<kind> -o yaml | grep -A10 aggregatedStatus
```

判断标准：改 CR 的副本字段后，RB 的 `spec.clusters` 能按策略变化；成员集群状态能回聚到 `aggregatedStatus`。

### 4.3 多模板资源与"一次分发多种资源"

两件事容易混：

- **一条 PP 可以选中多种资源**（Deployment + Service + ConfigMap），但每种资源各自生成**独立的 RB 和 Work**，不会打包进同一个 Work。所以排查时不要在一个 Work 里找全部资源。
- **一个资源包含多个 Pod 模板**（典型如 `FlinkDeployment` 的 jobManager/taskManager，或平台自定义的 Rollout CRD）时，必须通过 ResourceInterpreter 明确"副本怎么算、怎么改"，否则 Karmada 会把它当成无副本资源，`Divided`/`Weighted` 都不会生效。

实践建议：

- 用 `labelSelector` 而不是逐个 `name` 选中资源，避免新增资源漏配策略；
- 用 `conflictResolution: Overwrite`（默认 `Abort`）明确"Karmada 是唯一管理者"，否则成员集群上手工改过的字段会导致 apply 冲突；
- 观察每个资源各自的 Work：`kk get work -n karmada-es-member1 -o yaml`，看 `status.manifestStatuses` 判断哪条 manifest 失败。

### 4.4 karmada-search：跨集群资源检索

`karmada-search` 是聚合 apiserver + 缓存：把成员集群的资源（Pod、Deployment、Event、自定义资源）按需缓存到控制面，供统一查询/列表/watch，避免逐个集群 `kubectl`。

落地步骤（组件默认不装）：

```bash
kubectl --context karmada-host apply -f artifacts/deploy/karmada-search.yaml
kubectl --context karmada-host apply -f artifacts/deploy/karmada-search-apiservice.yaml
```

然后创建 `ResourceRegistry` 声明"缓存哪些资源、从哪些集群缓存"：

```yaml
apiVersion: search.karmada.io/v1alpha1
kind: ResourceRegistry
metadata:
  name: cache-pods
spec:
  resourceSelectors:
    - apiVersion: v1
      kind: Pod
  # 可选：限定目标集群（字段以当前版本 CRD 为准）
```

```bash
kk get resourceregistry
# 缓存生效后，通过 karmada-search 的聚合 API 统一查询（用 kubectl get --raw 访问 search.karmada.io
# 下的路径，具体格式随版本略有差异，以当前版本的 CRD/文档为准），无需逐个集群切换 context
```

适用：统一巡检、事件汇总、跨集群排障。注意缓存有延迟，不适合做实时强一致的查询。

### 4.5 karmada-metrics-adapter 与 FederatedHPA

Karmada 的 HPA 是"全局副本决策 + 局部执行"：

```
FederatedHPA（控制面） → 读取各成员集群指标（经 karmada-metrics-adapter 聚合）
        │
        ├─▶ 修改控制面资源模板的 spec.replicas
        └─▶ scheduler 按 PP 的副本策略重新切分到成员集群
```

```bash
# 部署 metrics adapter（local-up 已给成员集群装了 metrics-server）
hack/deploy-metrics-adapter.sh

kk -n karmada-demo apply -f docs/learning-path/manifests/50-federatedhpa.yaml
kk -n karmada-demo get federatedhpa
kk -n karmada-demo get deploy demo-web -o jsonpath='{.spec.replicas}{"\n"}'
```

要点：

- `FederatedHPA` 改的是**控制面模板**，不是直接改成员集群；成员集群上的副本变化由调度链路完成。
- 指标来自各成员集群的 metrics-server，所以成员集群侧必须有可用指标（`kubectl --context member1 top pods` 能出数）。
- 与 `Duplicated` 组合要小心：全量复制 + 自动扩缩会在每个集群都翻倍，通常配 `Divided` 使用。

### 4.6 与 ArgoCD 的 GitOps 组合

两种常见分工，别混着用：

| 模式 | 谁管什么 | 注意点 |
| --- | --- | --- |
| ArgoCD → Karmada（推荐） | ArgoCD 把 Karmada 控制面当成一个"集群"，同步 PP/RB/Work 所需的对象；Karmada 负责下发到成员集群 | 需要把 `karmada-apiserver` 注册为 ArgoCD cluster；ArgoCD 的 health 检查不认识 `Work`，要自定义 health check |
| ArgoCD → 成员集群 + Karmada 并存 | ArgoCD 直接同步业务 YAML 到成员集群，Karmada 只管策略/容灾 | 两边都写同一份资源会互相覆盖，必须明确"单一写入方" |

实践建议：

- 让 ArgoCD 只同步"控制面对象"（PP/OverridePolicy/业务模板），成员集群由 Karmada 独占写入；
- 关掉 ArgoCD 对 Karmada 生成对象的 prune，避免它把 `Work`/`ResourceBinding` 当孤儿删除；
- GitOps 仓库按"应用 → 策略 → 覆盖"分层，环境差异用 Override 表达，而不是复制多份 YAML。

---

## 5. 源码：按链路顺序读，而不是按目录顺序读

### 5.1 方法论：一条 YAML 走到底

不要从 `pkg/` 目录树开始读。准备一条"带 override + 副本切分 + 打散"的 Deployment，把它当成一条请求，按事件发生顺序追：

```bash
kk apply -f docs/learning-path/manifests/01-deployment.yaml
# 清掉前面实验用的策略，避免多条策略同时认领同一个 Deployment
kk -n karmada-demo delete pp --all --ignore-not-found
kk -n karmada-demo apply -f docs/learning-path/manifests/40-mainline-pp.yaml
kk -n karmada-demo apply -f docs/learning-path/manifests/41-mainline-override.yaml
```

这条主线的预期结果：6 副本、按 zone 打散到两个集群、member2 镜像被覆盖。

| 顺序 | 发生了什么 | 代码入口 | 观察点 |
| --- | --- | --- | --- |
| 1 | 进程启动、控制器注册 | `cmd/controller-manager/app/controllermanager.go`、`cmd/scheduler/app/` | 启动日志里的 controller 列表 |
| 2 | informer 收到 Deployment 事件 | `pkg/detector/detector.go` | 日志 `Reconciling object` |
| 3 | 匹配 PP/CPP，创建/更新 RB | `pkg/detector/detector.go`、`pkg/detector/policy.go` | RB 的 `spec.resource`、`spec.clusters` |
| 4 | 调度器为 RB 选集群、算副本 | `pkg/scheduler/scheduler.go`、`pkg/scheduler/core/` | RB `spec.clusters`、`Scheduled` 条件 |
| 5 | binding controller 生成/更新 Work | `pkg/controllers/binding/` | `karmada-es-*` 下的 Work |
| 6 | execution controller 把 Work apply 到成员集群 | `pkg/controllers/execution/execution_controller.go` | Work `Applied` 条件、成员集群资源 |
| 7 | 状态回传与聚合 | `pkg/controllers/status/work_status_controller.go`、`rb_status_controller.go` | `manifestStatuses` → `aggregatedStatus` |
| 8 | 故障时驱逐与清理 | `pkg/controllers/gracefuleviction/`、`pkg/controllers/taint/` | `gracefulEvictionTasks` |

### 5.2 进程入口：先看装配，再看逻辑

```bash
ls cmd
# agent  aggregated-apiserver  controller-manager  descheduler  karmada-search
# karmadactl  kubectl-karmada  metrics-adapter  scheduler  scheduler-estimator  webhook
```

- `cmd/controller-manager/app/controllermanager.go`：所有控制器的注册表，**先在这里找到控制器名字**（与 `--controllers` 参数对应），再去看实现。
- `cmd/controller-manager/app/options/options.go`：参数与默认值，读源码时对照 `--help` 最省事。
- `cmd/scheduler/app/`：调度器装配（framework 插件注册、cache、leader election）。
- `cmd/agent/app/`：pull 模式 agent 的装配，和 controller-manager 有大量复用。

> 版本差异：当前版本（v1.10 及以后）目录已去掉 `karmada-` 前缀；只有更老的文档里才见到 `cmd/karmada-controller-manager`、`cmd/karmada-scheduler`、`cmd/karmada-agent`。以 `ls cmd` 为准。

### 5.3 API 层：只读三个包

| 包 | 关键类型 | 读什么 |
| --- | --- | --- |
| `pkg/apis/policy/v1alpha1` | `PropagationPolicy`、`Placement`、`ClusterAffinity`、`SpreadConstraint`、`ReplicaSchedulingStrategy`、`Toleration`、`OverridePolicy` | 你的 YAML 每个字段最终变成哪个结构体 |
| `pkg/apis/work/v1alpha2` | `ResourceBinding`、`ClusterResourceBinding`、`BindingStatus`、`AggregatedStatus`、`GracefulEvictionTask` | "账本"长什么样、驱逐任务有哪些字段 |
| `pkg/apis/work/v1alpha1` | `Work`、`Manifest`、`ManifestStatus`、`WorkStatus` | 投递单结构与状态条件（`Applied` 等） |
| `pkg/apis/cluster/v1alpha1` | `Cluster`、`Taint`、`ClusterCondition` | 集群画像、污点与健康条件；`well_known_constants.go` 里有 `cluster.karmada.io/not-ready` 等常量 |

读法建议：把 `kk get rb -o yaml` 的输出和 `ResourceBinding` 结构体对照着看，比读文档快。

### 5.4 detector：谁把资源和策略撮合在一起

`pkg/detector/` 是整个链路的起点：

- `detector.go`：监听资源模板（Deployment/Service/CRD...），匹配到策略后创建/更新 RB；同时处理"资源被删除/策略变更"的回收逻辑。
- `policy.go`：维护策略索引与匹配（resourceSelector → policy），决定一个资源归哪条 PP/CPP 管。
- `claim.go`：处理"资源被哪条策略认领"的元数据与抢占（多条策略命中时的 conflictResolution）。
- `preemption.go`：抢占相关逻辑。

观察技巧：把 `karmada-controller-manager` 日志级别调到 `--v=4`，再改一次 Deployment 的镜像，看 detector 打印的 key 与最终 RB 是否一致。

### 5.5 binding controller：从"决定"到"投递单"

`pkg/controllers/binding/` 负责：

1. 读取 RB 的 `spec.clusters`；
2. 按 Override 计算每个集群的最终 manifest；
3. 创建/更新/删除对应集群的 Work；
4. 处理不再被选中的集群 → 生成 `gracefulEvictionTasks`（而不是直接删）；
5. 维护 finalizer，保证"先清 Work 再删 RB"。

排查思路：如果 RB 有了但 Work 没有，先看 RB 的 `spec.clusters` 是否为空（调度没结果），再看 binding controller 日志里是否有 render/override 报错。

### 5.6 execution 与 status：真正碰成员集群的地方

`pkg/controllers/execution/execution_controller.go`（push 模式）：

- 从 Work 的**命名空间**反推集群名：`names.GetClusterName(work.Namespace)`，所以 Work 必须放在 `karmada-es-<cluster>`；
- 集群 `NotReady` 时**暂停同步**并返回错误重试（这就是"故障集群上的 Work 不再变化"的原因）；
- `syncWork → syncToClusters → tryCreateOrUpdateWorkload`：逐条 manifest 创建或更新，失败会写 `Applied=False` 条件；
- 删除 Work 时先清理成员集群资源，再摘 finalizer。

`pkg/controllers/status/`：

- `work_status_controller.go`：从成员集群收集资源状态，写回 Work 的 `manifestStatuses`；
- `rb_status_controller.go` / `crb_status_controller.go`：把多个 Work 的状态聚合到 RB 的 `aggregatedStatus` 与条件；
- `cluster_status_controller.go`：集群健康探测与条件更新（容灾链路的起点）。

### 5.7 scheduler：过滤、打分、切副本

`pkg/scheduler/`：

- `scheduler.go`：调度主循环，从队列取 RB，调用 framework；
- `framework/interface.go`：插件接口（Filter / Score / SelectClusters 等）；
- `framework/plugins/`：`clusteraffinity`、`tainttoleration`、`spreadconstraint`、`clusterlocality`、`workloadaffinity` 等，**和你在 YAML 里写的字段一一对应**；
- `core/`：通用调度算法与副本分配（`Divided` 的切分、`Weighted` 的权重计算都在这里）；
- `cache/`：集群与资源快照。

读法：先只读 `clusteraffinity` 和 `tainttoleration` 两个插件（最短、最直观），确认"过滤器"如何排除集群；再读 `spreadconstraint`（分组逻辑）；最后看 `core` 里副本分配。`pkg/scheduler/scheduler_test.go` 是很好的行为说明书。

### 5.8 resourceinterpreter：Karmada 的"资源语义适配层"

`pkg/resourceinterpreter/`：

- `default/`：内置解释器（`default/native` 覆盖 Deployment/StatefulSet/Job/Service/PVC 等原生资源）；
- `customized/`：自定义解释器，包括 `ResourceInterpreterCustomization` 的 Lua 脚本与 webhook 解释器；
- `interpreter.go`：统一入口，按 GVK 分发到内置或自定义解释器。

调用点主要在 detector（读副本、依赖）、binding（retain/prune）、status（聚合）。想让自定义 CRD 支持副本调度，改这里而不是改 scheduler。

### 5.9 pull 模式（agent）的差异

`cmd/agent` + `pkg/controllers/execution` 的 pull 分支：

- agent 部署在成员集群内，**反向** watch 控制面的 Work（按 `karmada-es-<cluster>` 命名空间过滤）；
- 不需要控制面能访问成员集群 apiserver（适合边缘/网络隔离）；
- 状态回写同样走 Work → RB 链路，所以上层控制器逻辑基本复用。

---

## 附录 A：命令速查

```bash
# 控制面
kubectl --context karmada-host -n karmada-system get pods
kk get --raw /version
kk get crd | grep karmada

# 集群
kk get cluster -o wide
kk get cluster member1 -o yaml | sed -n '/spec:/,/status:/p'

# 策略与链路
kk get pp,cpp -A
kk get rb,crb -A -o wide
kk get work -A
kk get work -n karmada-es-member1 -o yaml

# 成员集群
kubectl --context member1 -n karmada-demo get deploy,pod -o wide
kubectl --context member2 -n karmada-demo get deploy,pod -o wide

# 事件与日志
kk -n karmada-demo get events --sort-by=.lastTimestamp
kubectl --context karmada-host -n karmada-system logs deploy/karmada-controller-manager --tail=200
kubectl --context karmada-host -n karmada-system logs deploy/karmada-scheduler --tail=200
```

## 附录 B：manifests 索引

| 文件 | 用途 | 对应章节 |
| --- | --- | --- |
| `manifests/00-namespace.yaml` | 示例命名空间 | 2.2 |
| `manifests/01-deployment.yaml` | demo-web Deployment + Service | 2.2 |
| `manifests/10-pp-duplicated.yaml` | Duplicated 全量双活 | 2.2 / 3.1 |
| `manifests/11-pp-divided-weighted.yaml` | Divided + Weighted 3:1 | 2.4 / 3.1 |
| `manifests/12-pp-spread-zone.yaml` | 按 zone 打散 | 2.5 / 3.1 |
| `manifests/13-pp-region-affinity.yaml` | 按 region 就近 | 2.5 / 3.1 |
| `manifests/20-override-member1.yaml` | OverridePolicy（镜像/env） | 2.3 |
| `manifests/30-taint-standby.yaml` | 给备集群打污点（merge patch） | 2.6 / 3.2 |
| `manifests/31-taint-clear.yaml` | 清空集群污点（merge patch） | 2.6 / 3.2 |
| `manifests/32-pp-hotstandby.yaml` | 带 toleration 的热备策略 | 2.6 / 3.2 |
| `manifests/33-override-standby-zero.yaml` | 备集群副本压 0（温备） | 3.2 |
| `manifests/34-override-standby-on.yaml` | 切换时拉起备集群副本 | 3.2 |
| `manifests/40-mainline-pp.yaml` | 源码主线策略（亲和+打散+权重） | 5.1 |
| `manifests/41-mainline-override.yaml` | 源码主线覆盖 | 5.1 |
| `manifests/50-federatedhpa.yaml` | FederatedHPA 示例 | 4.5 |

## 附录 C：常见问题排查

| 现象 | 优先检查 |
| --- | --- |
| `kubectl --context karmada-host get rb` 为空 | RB/Work 在 `karmada-apiserver`，不是 host 集群 |
| 有 PP 但没 RB | `resourceSelectors` 的 apiVersion/kind/namespace 是否精确匹配；策略与资源是否同命名空间；detector 日志 |
| 有 RB 但 `spec.clusters` 为空 | 看 RB 的 `Scheduled` 条件 message；集群是否 Ready、污点是否被容忍、`minGroups` 是否可满足 |
| 有 Work 但成员集群没资源 | Work 的 `Applied` 条件与 `manifestStatuses`；成员集群 RBAC/命名空间；execution 日志 |
| Override 不生效 | Work 上的 `policy.karmada.io/applied-overrides`；`targetCluster` 是否匹配；JSON Patch 路径是否正确 |
| `replicaSchedulingType: Weighted` 报错 | `Weighted` 属于 `replicaDivisionPreference` |
| 集群 NotReady 很久不迁移 | `--cluster-monitor-grace-period`/`--cluster-failure-threshold`；`--enable-taint-manager`；再看 taint 与 `gracefulEvictionTasks` |
| 恢复后副本没回切 | 预期行为；用 `karmada-descheduler` 或手工调整权重/副本 |
| 副本切分比例不符 | 副本太少、容量约束、权重只是意向；看调度器打分日志 |
| 自定义 CR 不分发/不聚合状态 | 是否注册 ResourceInterpreter；`aggregateStatus`/`interpretReplica` 是否实现 |

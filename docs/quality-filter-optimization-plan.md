# AI Infra Paper Radar 质量过滤与排序优化方案

状态：**待审阅，不实施代码修改**  
日期：2026-12-19  
适用仓库：`/home/ubuntu/daily-arXiv-self-hosted`（`self-hosted` 分支）

---

## 1. 背景与当前问题

### 1.1 当前生产流水线

```text
arxiv-producer.timer
  → producer.producer：按 CATEGORIES=cs.SE,cs.LG,cs.CL 抓取 arXiv 元数据
  → 写入 papers / paper_versions / analysis_jobs（PENDING）

arxiv-consumer.timer + consumer-scheduler.timer
  → consumer.consumer：调 LLM 分析标题+摘要，写 analysis_results
      decision: INCLUDE / UNCERTAIN / EXCLUDE
      relevance: 0-10
      payload: 12 个结构化字段

publisher.publisher
  → publisher 按 PUBLISH_DECISIONS=INCLUDE、当前 profile、排除类别筛选
  → 输出 data/<date>_AI_enhanced_English.jsonl + Evidence.json + manifest

quality.collector
  → 只对 displayed 论文采集 metadata-only 证据：
      arXiv metadata、GitHub 仓库可访问性/活跃度
  → 已移除 Semantic Scholar / 引用采集

retention
  → RETENTION_DAYS=365，默认 CLEANUP_DRY_RUN=true
```

### 1.2 当前不足

1. **只有 LLM 相关性分数，没有独立质量分**
   - `relevance` 衡量“是否匹配研究方向”，不衡量工程质量、作者信誉、机构/实验室能力、可复现性。
   - `engineer_value` 等字段只是摘要重写，没有进入可比较的排序模型。

2. **当前可信作者/机构加权非常有限**
   - `ai/trusted_entities.json` 是 OpenAlex 自动生成的 60 位作者 / 30 个机构快照。
   - `publisher.trusted_entities` 只在发布时做 `relevance +1` 封顶 10 的 boost；不参与独立质量评分，也不是后端过滤条件。
   - 别名匹配只靠规范化全名，存在重名误匹配风险。

3. **“实际工程成果”还没有进入过滤逻辑**
   - 目前只有 GitHub repository 声明访问性、stars/forks/push 证据。
   - 没有 Project Registry（FlashAttention、Triton、vLLM、Megatron-LM 等），也没有作者与开源项目核心贡献者的映射。

4. **May 2026 回填暴露了规模/成本问题**
   - 2026-05-01 至 2026-06-01 已回填 **9,666 篇**论文（10,637 条类别记录去重后）。
   - 当前仍有 **9,622 个 PENDING** 分析任务。
   - 现有配置 `MAX_PAPERS_PER_TRIGGER=10`，且 `QUOTA_COOLDOWN` 默认 5h10m；按现配置需要数月才能排完。
   - 当前所有自动化 timer 已暂停，队列保持冻结，`arxiv-api` / `arxiv-web` 常驻服务正常。

5. **初步数据观察（2026-12-19 快照）**
   - May 论文 9,666 篇中，当前 60 人可信作者名单 + 机构信息匹配到 68 篇。
   - 人工抽查可见重名风险：例如 `Wei-Ming Chen` 匹配到多个不同主题论文，不能仅凭姓名直接认定。
   - 因此 V1 必须把“姓名匹配”降级为候选索引；进入推荐列表前必须通过外部作者/机构 ID 核验（见 4.6）。
   - 标题/摘要中出现明确 GitHub URL 的约 889 篇。
   - 标题/摘要出现 kernel/compiler/inference serving/Megatron/vLLM/Triton 等工程关键词的约 543 篇，但关键词不能等同工程质量。

---

## 2. 目标与非目标

### 目标

1. 在保留现有 LLM 语义分类能力的基础上，增加**独立、可解释、可复现的质量评分与过滤模块**。
2. 引入四类信誉库：
   - Author Registry（作者）
   - Organization Registry（机构/公司）
   - Lab Registry（实验室/团队）
   - Project Registry（实际工程项目及核心贡献者）
3. 把“知名作者/机构”作为**优先浏览信号**，把“实际工程成果/项目贡献/可复现代码”作为**更强信誉信号**。
4. **默认只展示高置信背书论文**：经身份核验的大机构/大公司/知名作者/高校/核心项目贡献者；非知名团队仅作为**独立探索池**保留，默认不混入主列表，需显式开启。
5. 输出可解释字段到发布 JSONL：分数、分项、匹配到的作者/机构/实验室/项目、证据来源、覆盖率。
6. 为 May 9,622 个 PENDING 任务设计**受控筛选/回填策略**，先验证再开放 LLM 分析，避免盲目消耗 token。

### 非目标

- 不修改现有 `relevance` 模型分数；质量分独立保存。
- 不读论文正文，不要求新 LLM 猜测摘要缺失的实验细节。
- 不在 V1 删除旧论文、旧分析结果或旧 citation 表。
- 不自动恢复所有 timer；实现完成并验收后再由用户决定启用节奏。
- 不把机构/作者声誉直接等同于论文质量，不允许单一维度一票通过。

---

## 3. 建议的整体流水线

```text
[Producer 抓取元数据]
      │
      ▼
[Stage A: 现有 LLM 语义分析]  ← 保持原 profile / decision / relevance
      │  Title + Abstract + Research Focus
      ▼
[Stage B: 独立质量排序模块 Quality Ranking]
      │
      ├─ Author Registry 匹配（作者）
      ├─ Organization Registry 匹配（机构）
      ├─ Lab Registry 匹配（实验室/团队）
      ├─ Project Registry 匹配（项目/仓库/核心贡献者）
      ├─ GitHub evidence（可访问性、stars/forks、archived、push）
      ├─ arXiv metadata publication evidence（comments/journal_ref/doi）
      └─ 可选的 Stage B LLM 质量维度评审（缺信息必须 unknown）
      │
      ▼
[Stage C: 过滤/分发规则]
      │  原有 decision INCLUDE
      │  + quality score / trusted match / engineering evidence
      │  + curated-only default; optional separate exploration pool (off by default)
      ▼
[Publisher + Web]
      │  plaintext JSONL / Evidence.json / manifest
      │  + quality_score / quality_components / registry_matches / tags
      ▼
[UI]
      质量分排序、可信标签、项目/工程证据标签、筛选 chip
```

### 推荐实现为独立模块

增加例如：

```text
quality/ranking/
  registry.py       # 四类 registry 加载、规范化、别名、消歧
  match.py          # 作者/机构/实验室/项目匹配
  score.py          # 0-100 质量评分及各分项
  filter.py         # curated/engineering/exploration 分发逻辑
  report.py         # dry-run 质量筛选报告
```

与现有 `quality.collector`（证据采集）解耦，避免继续扩大 collector 的职责。

---

## 4. 四个 Registry 设计

建议使用带版本号的 JSON 快照（例如 `registries/*.json`）而不是把逻辑写死在代码里；每个条目必须带来源、更新时间和置信度。

### 4.1 Author Registry

```json
{
  "schema_version": 1,
  "snapshot_id": "sha256:...",
  "authors": [
    {
      "openalex_id": "A...",
      "name": "Tri Dao",
      "aliases": ["Tri Dao", "Dao, Tri"],
      "affiliations": ["Princeton University", "Stanford University"],
      "labs": ["..."]
      "representative_projects": ["flash-attention", "cutlass"],
      "tier": "A",
      "engineering_weight": 1.0,
      "provenance": ["openalex", "github_contributor"],
      "updated_at": "2026-12-19"
    }
  ]
}
```

字段要求：

- 唯一身份优先使用 OpenAlex ID；GitHub login 作为辅助。
- `aliases` 仅包含可验证的姓名变体，禁止自动生成可能重名的短名。
- `affiliations`、`labs`、`representative_projects` 是匹配依据和展示依据，不直接冒充当前论文作者单位。
- `tier`/`engineering_weight` 明确来源和方法，不能由 LLM 凭名气生成。
- 第一版可从现有 OpenAlex 检索扩展到：
  - 用户提供的核心作者列表；
  - OpenAlex 高引用/领域关键词作者；
  - GitHub 项目核心贡献者；
  - 项目主页/论文作者映射。

### 4.2 Organization Registry

覆盖企业、高校、研究机构：

```json
{
  "openalex_id": "I...",
  "name": "NVIDIA",
  "aliases": ["NVIDIA", "Nvidia (United States)", "NVIDIA Corporation"],
  "type": "company",
  "focus": ["gpu_architecture", "kernels", "training", "inference"],
  "provenance": ["openalex"]
}
```

注意：

- 企业整体不能直接等于所有团队质量；V1 仅作为 `organization_match` 加分，不应覆盖“实验室/项目贡献”更强信号。
- 同一公司不同团队通过 `Lab Registry` 细分，例如 NVIDIA 架构/编译器团队、Microsoft Systems Research、DeepSeek Infra 等。
- 匹配论文机构需要 affiliations 数据。**arXiv metadata 只有作者姓名**；当前可通过匹配到的作者 registry 获得“作者关联机构”，或后续接入 OpenAlex paper DOI 解析出 authorships/institutions。没有数据时必须输出 `unknown`，不能把作者单位硬说成整篇论文所有作者单位。

### 4.3 Lab Registry

```json
{
  "id": "stanford-flash-attention-team",
  "name": "FlashAttention / Dao Lab",
  "organization": "Stanford University",
  "leaders": ["Tri Dao"],
  "members": ["Daniel Y. Fu", "..."],
  "focus": ["gpu_kernel", "attention"],
  "provenance": ["github_contributors", "openalex"]
}
```

V1 可以先从 Project Registry 的 maintainer + Author affiliations 自动生成核心实验室条目，不必人工穷举。

### 4.4 Project Registry（重点）

这是“实际工程成果”的核心库，建议独立于论文库维护：

```json
{
  "project_id": "flash-attention",
  "name": "FlashAttention",
  "repo": "Dao-AILab/flash-attention",
  "urls": [
    "https://github.com/Dao-AILab/flash-attention"
  ],
  "domain": ["attention", "gpu_kernel", "training"],
  "core_contributors": [
    {
      "github_login": "tri-dao",
      "author_names": ["Tri Dao"],
      "openalex_id": "A...",
      "evidence": "maintainer"
    }
  ],
  "observations": {
    "stars": 0,
    "last_pushed_at": "2026-12-01",
    "accessible": true,
    "archived": false
  },
  "provenance": ["github_api", "seed_project_list"],
  "updated_at": "2026-12-19"
}
```

首批种子项目可从用户建议和自己领域范围生成：

- `flash-attention`
- `cutlass`
- `triton`
- `FlashInfer`
- `DeepEP`
- `Megatron-LM`
- `DeepSpeed`
- `vLLM`
- `SGLang`
- `TensorRT-LLM`
- `TVM`
- `MLC-LLM`
- `llama.cpp`
- 以及后续通过 GitHub + 论文引用自动发现的项目

后续扩展原则：

- 只从**公开、可验证、有真实代码和贡献记录**的仓库/组织加入。
- GitHub 贡献者名单要抓取 top contributors / maintainers，并保留 hit 证据（提交数、角色或贡献者页面链接）。
- 项目与论文匹配信号：
  1. 论文摘要/comments 中显式 GitHub URL 命中 Project Registry；
  2. 论文作者姓名命中项目核心贡献者；
  3. 可选后续：论文 PDF/README 中的项目名匹配（需先扩展 metadata/协议，V1 可先只做摘要+comments）。

### 4.5 匹配与消歧规则

这是本项目最容易出错的地方：

1. 姓名规范化：NFKD 去重音、casefold、标点转空格、合并空白。
2. 不使用姓氏模糊匹配，不做“包含作者名即匹配”。
3. 每个别名全局唯一；如果一个别名对应多个不同 OpenAlex ID，标记为 ambiguous，**默认不自动加分、不得进入 curated**，输出 `ambiguous_match`；必须按下文 4.6 做 OpenAlex Work 论文级精确身份核验。
4. 机构/实验室匹配优先通过 OpenAlex ID 或完整唯一别名；不能从作者推测整篇所有机构。
5. 项目/代码匹配：
   - 显式 GitHub URL 必须位于合法 GitHub owner/repo 形式；
   - 项目仓库通过 GitHub evidence 验证 accessible；
   - archived 仓库降权或标 unavailable；
   - stars/forks/pushed_at 作为辅助活跃度，不机械等同于质量。
6. 所有匹配必须记录：
   - registry snapshot id
   - matched entity id/name
   - match basis（alias / repo URL / contributor）
   - confidence（high/medium/low）
   - ambiguity 状态


### 4.6 同名消歧与身份核验（解决 Wei-Ming Chen 这类误匹配）

**核心原则：姓名只能作为候选人，不能作为作者身份或机构归属的最终依据。**

当前 `Wei-Ming Chen` 等普通姓名在 OpenAlex 中存在多个不同作者 ID；单靠规范化全名会把量子、视觉、系统等完全不相关的论文都判为可信作者命中。采用以下五步身份核验。

#### 第一步：Registry 规范化与歧义标注

- Author Registry 以 OpenAlex `author.id` 为唯一主键；同时保存 ORCID（若 OpenAlex 有）、规范化姓名、有 `provenance` 的别名。
- 构建 Registry 时，不仅检查候选名单内部冲突，还要检查 OpenAlex 同名作者：如果一个规范化姓名对应多个不同 OpenAlex author ID，标记 `ambiguous_author_name=true`。
- `ambiguous_author_name=true` 的姓名（如 `Wei-Ming Chen`）**禁止进入自动 curated 过滤**；只能由后续的论文身份解析确认为具体哪个 OpenAlex ID，或由人工在 Registry 中显式绑定。
- 不生成“自动去掉中间名”的宽泛别名作为高置信匹配；宽泛别名只用于候选召回，最终必须核验 ID。

#### 第二步：论文级精确身份解析（主方案）

对进入候选集的论文，按 arXiv ID/DOI 查 OpenAlex Work，而不是只凭姓名匹配：

1. 用论文 arXiv ID 构造 DOI：`10.48550/arXiv.<arxiv_id>`（按 OpenAlex 支持的 DOI URL 编码规则）。
2. 查询 OpenAlex Work（使用批量 filter/cache 降低成本），必须验证：
   - OpenAlex 返回的标题与本地 `paper_versions.title` 规范化后**完全一致**（或达到严格相似度阈值且年份/摘要哈希一致）；
   - 返回 `authorships[]` 中的 `author.id`；
   - 返回的 `institutions[]` / `raw_affiliation_strings`（如有）。
3. 按作者顺序和规范化姓名，把 `authorships[]` 对齐到 arXiv `authors_json`；只有 OpenAlex `author.id` 命中 Author Registry 才算 `verified_trusted_author`。
4. 机构必须来自论文自身 OpenAlex `authorships[].institutions[].id` 或 `raw_affiliation_strings` 的精确别名匹配，才可标为 `verified_top_org` / `verified_top_university` / `verified_lab`。
5. 如果 OpenAlex 返回缺失（新论文尚未索引、无 institution、标题/作者冲突），标记 `identity_unverified` 或 `identity_conflict`；**不得用作者 profile 的机构冒充该论文机构，也不得靠姓名回退进 curated**。

#### 第三步：外部数据缺失时的保守回退

- **只做候选提示**：唯一规范化姓名 + 摘要/主题关键词与作者 Registry 的研究方向有明确重叠 + 同主题项目关键词命中，标记 `name_only_low_confidence`。
- `name_only_low_confidence` 不满足 curated 条件，只允许出现在独立探索池/待核验池。
- 如果作者姓名本身 `ambiguous_author_name=true`，即使主题看似相关也不自动升级为 verified；必须解析到唯一 OpenAlex author ID 或人工确认。
- 机构/实验室没有论文级 affiliations 数据时输出 `unknown`，不要从“作者曾在某公司/高校”推断整篇论文归属。

#### 第四步：项目/实际工程成果的身份核验

- Project Registry 也记录 GitHub `repo`、maintainer/core contributor 的 GitHub login、OpenAlex author ID（经姓名 + commit/贡献者证据映射）；不直接拿 GitHub 用户名和论文作者名做纯字符串匹配。
- 强工程信号必须满足至少一项：
  - 论文摘要/comments 中的 GitHub URL 命中 Project Registry 且仓库可访问；
  - 论文作者 OpenAlex ID 与 Project Registry 核心贡献者 OpenAlex ID 一致（且贡献记录可验证）；
  - 代码仓库可访问 + 非 archived + 有近期活动/核心维护记录。
- 仅“摘要里出现 GitHub URL”不算 curated 资格，只算工程线索。

#### 第五步：审计字段与冲突处理

每条匹配输出：

```json
{
  "identity_verified": true,
  "identity_method": "openalex_work_doi_authorships",
  "openalex_work_id": "https://openalex.org/W...",
  "title_match": "exact_normalized",
  "matched_authors": [
    {"name": "Tri Dao", "openalex_id": "A5091734792", "verified": true}
  ],
  "matched_institutions": [
    {"openalex_id": "I...", "name": "Princeton University", "basis": "paper_authorship"}
  ],
  "ambiguous_names": ["Wei-Ming Chen"],
  "conflicts": [],
  "confidence": "high"
}
```

- 标题不匹配、作者数量/顺序矛盾、机构 ID 冲突、论文 arXiv ID 与 DOI 不匹配：标记 `identity_conflict`，排除出 curated。
- 所有身份查询按 `(arxiv_id, version)` 缓存到 DB，记录 `resolved_at_ms`、source、registry snapshot id，供审计和重跑。
- 仅在候选集上做 OpenAlex Work 查询（先用姓名唯一性/项目词/GitHub link 做候选召回），不要对 9,622 篇无差别消耗 OpenAlex 配额；使用批量查询和持久化缓存。

#### 对 Wei-Ming Chen 的具体处理

- 构建 Registry 时发现该姓名对应多个 OpenAlex author ID → 标记 `ambiguous_author_name=true`。
- 旧逻辑的 68 个 May 命中中所有仅凭 `Wei-Ming Chen` 得到的条目全部移出 curated 候选。
- 如果某篇论文的 OpenAlex Work 返回的 `author.id` 明确属于 Registry 中某位 `Wei-Ming Chen` 且标题核验通过，才能保留该具体身份；否则只进入待核验/探索池。

### 4.7 初始 Registry Seed：2025 年顶会 + GitHub 项目

当前 `ai/trusted_entities.json`（60 位作者 / 30 个机构）只是 OpenAlex 关键词检索的第一版，**不是完整名单**：没有 Lab Registry、Project Registry，也没有按顶会/年份/作者角色做质量分层；不能直接把它当作最终“大机构/大公司/名校/知名作者”名单。

建议第一版 Registry 用 **2025 年顶会论文 + GitHub 种子项目**作为可审计 seed，再由身份解析模块验证：

#### A. Venue Seed（2025）

优先从 IEEE/ACM/USENIX/ML 顶会 2025 proceedings 抓取：
- Systems / Architecture / Compilers：`OSDI`, `SOSP`, `EuroSys`, `ASPLOS`, `ISCA`, `MICRO`, `HPCA`, `MLSys`, `NSDI`, `ATC`, `SC`, `PPoPP`, `CGO`, `PLDI`
- ML / NLP：`NeurIPS`, `ICML`, `ICLR`, `ACL`, `EMNLP`（只把与 AI Infra/训练推理/算子/agent 优化相关的论文纳入权重；其他方向降权）
- 数据源优先 OpenAlex `works` 的 venue/source id，缺失时用 OpenReview/官方 proceedings 补充；保留 venue 名称、年份、source id、paper URL。
- 每篇论文只从 OpenAlex `authorships[]` 提取 `author.id` 与 `institutions[].id`，不按姓名直接建库。

#### B. Seed 分层规则（避免“顶会所有作者 = 知名作者”）

- **Author Seed**
  - Tier A（强种子）：2025 顶会 **2 篇及以上**论文，或顶会第一/最后作者 + 代表项目核心贡献者/维护者；
  - Tier B（候选）：2025 顶会第一/最后作者（至少 1 篇，限定在 focus venue）；
  - 仅中间作者、或只出现一次的普通姓名：先放 `unverified_candidate`，不作为 curated 自动凭据；
  - 所有作者必须保存 OpenAlex `author.id`；同姓名对应多个 ID 时自动进入 `ambiguous_author_name`，禁止仅凭姓名进入 curated。
- **Organization / University Seed**
  - 从 2025 顶会论文 `authorships[].institutions[]` 聚合有论文产出的机构 ID；
  - 按去重顶会论文数、第一/最后作者数加权；companies 与 universities 分开；
  - 叠加用户显式指定的大厂/机构白名单（NVIDIA、AMD、DeepSeek、Meta、Microsoft、Google/DeepMind、OpenAI、Anthropic、Alibaba、ByteDance、Huawei 等；高校按实际论文产出排序）；
  - 大公司/大机构只作为 `verified_org`，不等于该论文所有团队都高质量；Lab/Project 细化优先级更高。
- **Lab Seed**
  - 由 Project Registry 的 maintainers + Author affiliations + 显式实验室（Berkeley Sky/BAIR、Stanford、MIT、CMU、UW、ETH、Princeton、清华、北大、上交、浙大、HKUST、NUS 等）生成；
  - 实验室必须带 institution 与成员 `author.id`/项目证据，不能只填学校名。
- **Project Seed**
  - 项目列表不来自顶会，而来自 GitHub：`flash-attention`, `cutlass`, `triton`, `FlashInfer`, `DeepEP`, `Megatron-LM`, `DeepSpeed`, `vLLM`, `SGLang`, `TensorRT-LLM`, `TVM`, `MLC-LLM`, `llama.cpp` 等；
  - 通过 GitHub API 抓取 maintainers、核心 contributors、最近提交、repo metadata；将 GitHub login→OpenAlex author.id 作为需要证据的映射，不靠用户名文本直接匹配。
- **Top conference 种子不是永久名单**
  - 每年重跑 2025/2026 seed；记录年份、venue id、author id、机构 id、来源 URL；
  - 2025 seed 只能覆盖 2025 年活跃作者；2026 新作者/新项目仍需 Project Registry 或探索池补充。

#### C. 预算与规模建议

- 不要把 NeurIPS/ICML 所有作者无差别加入 curated 名单：先提取 focus venue + first/last author + Project contributors，预计 300–800 位作者、80–150 个机构、30–60 个实验室、50–100 个项目，再由 dry-run 校准。
- 1 篇顶会论文只给 Tier B/candidate，不应凭此覆盖工程质量或长期信誉；Tier A/project evidence 才进入强过滤默认集。
- OpenAlex 抓 2025 顶会并批量核验身份需要额外 API 配额；所有查询缓存并记录 snapshot，避免每日重复拉取。

### 4.8 Semantic Scholar API 的定位：异步补充身份源，不是阻塞主链路的依赖

之前申请的 Semantic Scholar API key **可以派上用场**，但定位应是 **身份解析/信誉库的补充 provider**，不恢复引用采集/引用展示，也不放入 API、publisher 或 consumer 的同步调用路径。

#### 能提供什么

- 按精确 arXiv ID 查询论文：`GET /graph/v1/paper/arXiv:<id>?fields=title,externalIds,authors.authorId,authors.name,authors.affiliations,venue,publicationVenue`
- 按 S2 authorId 查询作者：`aliases`、`affiliations`、`homepage`、`paperCount`、`hIndex` 等身份/履历信号
- 可用 batch endpoint 降低请求数（仍须限流、重试、退避）
- 适合：
  - OpenAlex 未索引/缺少作者 ID 或机构时的补充核验；
  - 作者别名、S2 author ID 与 Registry 的交叉校验；
  - 2025 顶会/项目 seed 的作者身份补充。
- **不适合**：
  - 作为唯一身份依据（S2 author affiliations 也可能缺失/过时）；
  - 作为论文质量或引用数的自动硬过滤依据；
  - 在 publisher/API/consumer 请求线程中同步调用。

#### 可靠性与并发隔离设计

S2 实际遇到过 HTTP 429（即使带 key、按 3 秒间隔也不是稳定通过），因此必须是独立后台任务：

```text
identity_enrichment_queue（SQLite，独立表/独立锁）
        │
        ▼
单独的 systemd 进程/oneshot 服务：arxiv-identity-enricher.service
  ├─ 每次领取小批量候选论文（优先 curated 候选/待核验）
  ├─ 使用独立 ProviderBudget + 3s 最小间隔 + Retry-After/指数退避
  ├─ 单请求 timeout、最大响应字节、最大重试次数
  ├─ 429 时记录 provider_pause，不忙等、不影响其它任务
  ├─ 成功/失败写入 identity_resolutions 缓存
  └─ 退出或由 timer 下一次续跑

publisher / API / consumer 只读缓存结果，缓存缺失则保持 unverified，不阻塞
```

具体要求：

- **不要做成 API/Web 内部线程**；做成独立 user systemd 进程/oneshot + 独立 timer（或独立队列 worker），避免 GIL、SQLite 写锁和网络等待阻塞请求。
- `Semantic Scholar` 调用使用持久化限速：key 上限约 1 RPS（实际可能更严），最小间隔建议配置为 3 秒，429 遵循 `Retry-After`；无 `Retry-After` 时按指数退避（60s → 5min → 15min），设置最大尝试次数并记录 `provider_pause`。
- S2 失败只影响“是否获得额外身份确认”；OpenAlex 精确 Work 核验仍是主路径，失败时论文保持 `identity_unverified` 并排除出 curated，不阻塞其他论文。
- 只对候选/待核验论文入队，不对 9,622 篇全量论文无差别调用；批量请求优先。
- S2 key 只放在服务环境文件（权限 600），不写日志、不进报告；当前已验证并配置在 `/home/ubuntu/daily-arXiv-self-hosted/.env.local` 的 `SEMANTIC_SCHOLAR_API_KEY`（不在版本化文档/仓库中保存明文），实现独立 enricher 时直接读取该环境变量。

#### 新增配置建议

```env
IDENTITY_ENRICHER_ENABLED=1
IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED=1
SEMANTIC_SCHOLAR_API_KEY=...  # 已配置于 .env.local（600），不要提交到文档/仓库
SEMANTIC_SCHOLAR_MIN_INTERVAL_MS=3000
SEMANTIC_SCHOLAR_TIMEOUT_MS=10000
SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES=262144
SEMANTIC_SCHOLAR_MAX_ATTEMPTS=3
SEMANTIC_SCHOLAR_RUN_BUDGET=100
IDENTITY_ENRICHER_BATCH_SIZE=20
IDENTITY_ENRICHER_TTL_MS=2592000000
```

#### 数据输出

`identity_resolutions` 增补字段：

```json
{
  "semantic_scholar": {
    "status": "verified|ambiguous|not_found|rate_limited|error",
    "paper_id": "...",
    "author_ids": ["..."],
    "matched_author_ids": ["..."],
    "affiliations": ["..."],
    "attempts": 2,
    "observed_at_ms": 179...
  }
}
```

S2 结果只能作为补充来源，不能覆盖 OpenAlex/Registry 的精确冲突。若 Sources 冲突（S2 与 OpenAlex 作者/机构不一致），标记 `identity_conflict`，不进 curated。

---

## 5. 质量评分模型（建议 0–100）

评分发生在 LLM 语义分类之后，独立于 `decision` 和 `relevance`。

### 5.1 权重

| 维度 | 权重 | 数据来源 |
|---|---:|---|
| 与个人研究方向相关性 | 25 | 现有 `analysis_results.relevance`（0–10 归一化）+ topics/content tags |
| 工程技术创新程度 | 20 | 独立质量评审或规则：方法/工程贡献字段；无法判断时 unknown |
| 实验设计与验证可信度 | 15 | 摘要中是否给出实现/基线/真实工作负载/量化结果；缺信息 unknown |
| 作者历史工程成果 | 15 | Author Registry tier、Project Registry 核心贡献者、可验证历史项目 |
| 机构及实验室信誉 | 10 | Organization Registry + Lab Registry |
| 开源代码与可复现性 | 10 | GitHub 声明链接命中 Project Registry、仓库可访问性、活跃度 |
| 顶会/期刊录用情况 | 5 | arXiv metadata comments/journal_ref/DOI + 受控 venue 列表；未知 0/unknown |

> 注意：作者 + 机构/实验室两项目前合计 25 分，Project Registry/工程贡献是作者分中的重要证据，但**不单独让论文无条件通过**；实际工程成果还可通过代码/项目证据影响“开源与可复现”字段。

### 5.2 缺失值处理

必须区分：

- `known`：有可验证证据或明确结构化输出
- `unknown`：标题/摘要/元数据中没有信息，或无法消歧
- `inferred`：仅根据摘要声明推断，标记低置信度

计算建议：

```text
known_weight = sum(weight[i] for known components)
raw_score = sum(weight[i] * normalized_value[i]) / known_weight * 100
coverage = known_weight / 100
confidence_factor = 0.70 + 0.30 * coverage
final_score = round(raw_score * confidence_factor, 2)
```

显示字段至少包含：

```json
{
  "quality_score": 82.5,
  "quality_coverage": 0.80,
  "quality_rule_version": "v1",
  "quality_components": {
    "relevance": {"value": 0.9, "weight": 25, "source": "llm", "known": true},
    "engineering_innovation": {"value": null, "known": false, "reason": "abstract_insufficient"},
    "experiment_credibility": {"value": null, "known": false, "reason": "abstract_insufficient"},
    "author_track_record": {"value": 0.9, "weight": 15, "matched": ["Tri Dao"]},
    "organization_lab": {"value": 0.8, "weight": 10, "matched": ["Princeton University"]},
    "code_reproducibility": {"value": 1.0, "weight": 10, "repos": ["Dao-AILab/flash-attention"]},
    "venue": {"value": 0.0, "weight": 5, "known": false, "reason": "no_recorded_publication_info"}
  },
  "quality_tags": [
    "trusted_author",
    "trusted_project",
    "verified_repo",
    "abstract_only",
    "exploration"
  ]
}
```

**禁止**：把摘要没写的实验细节让 LLM 猜出一个具体分数；没有信息就输出 unknown，并在 UI 展示覆盖率。

---

## 6. 过滤与分发策略

### 6.1 默认强过滤：Curated Verified Only

保留现有 LLM semantic decision：

```text
base_eligible = decision == INCLUDE（现有生产规则，可配置）
```

**身份与机构门控优先于分数**：

```text
identity_verified =
    OpenAlex Work 标题/DOI 核验通过
    AND 至少一个作者/机构/实验室/项目贡献者通过 ID 核验
    AND 无 ambiguous_name / identity_conflict

curated_eligible =
    base_eligible
    AND identity_verified
    AND (
        verified_top_organization
        OR verified_top_university
        OR verified_lab
        OR verified_trusted_author
        OR verified_trusted_project_contributor
    )
```

补充规则：

- `verified_top_organization` / `verified_top_university` 必须来自论文本身的 OpenAlex authorships 机构 ID 或 `raw_affiliation_strings` 精确别名，不能靠作者 profile 猜测。
- `verified_trusted_project_contributor` 必须同时有 OpenAlex author ID 与 Project Registry core contributor 证据；仅姓名相同不算。
- 普通未知作者即使有 GitHub 链接，也不能进入 curated；GitHub 证据只作为探索池/待核验池的辅助信号，除非它是可信项目的核心贡献者/维护者。
- **默认页面只展示 curated**。探索池单独存储、默认关闭，不混入主列表；如后续开启，也必须与 curated 分开标记，不占用 curated 名额。
- 在 JSONL 添加 `quality_score`、`identity_resolution`、`curated`、`quality_tags`、`quality_rank`；不改变 `relevance_score` / `decision` 模型值。
- 页面筛选 chip：
  - `大机构/大公司`
  - `高校/实验室`
  - `知名作者`
  - `可信项目/工程成果`
  - `探索/待核验`（默认关闭/单独视图）

### 6.2 榜单与排序（默认不含未核验探索）

用户精力优先，默认按 curated 内的 `quality_score` 排序，页面只加载 curated：

```text
displayed = curated_eligible
sort = (quality_score DESC, quality_coverage DESC, relevance DESC)
```

如果以后希望保留探索渠道，使用**独立开关**而不是默认配额：

```text
QUALITY_DISCOVERY_ENABLED=0  # 默认关闭
QUALITY_DISCOVERY_RATIO=0.15 # 仅在显式开启时生效，且在单独的探索列表/标签中
```

探索名额不能通过“姓名相似”升级成 curated；未核验论文不得使用知名作者/机构标签。

### 6.3 May 2026 回填的受控筛选方案

当前状态：**已暂停所有 timer，9,622 个 PENDING 任务保留在库中**。在正式开放 consumer 之前按下面执行：

1. 构建并验证四类 Registry，先完成 Author Registry 的同名检测（特别把 `Wei-Ming Chen` 等标记为 ambiguous）。
2. 对 May 9,666 篇做 **metadata 候选召回**（不直接认定）：
   - 唯一规范化姓名/项目关键词/GitHub URL 召回候选；
   - 抽取 `paper_versions.summary` 中的显式 GitHub URL（producer 已将 `authors_json`、summary 入库）；
   - 工程关键词命中只作候选提示，不作为可信证据。
3. 对候选逐批执行 OpenAlex Work 精确身份解析（按 arXiv DOI，核验标题），得到 `verified_author` / `verified_institution` / `verified_lab` / `verified_project_contributor`。
4. 进行强过滤：只让 `curated_eligible` 进入 LLM 分析；`ambiguous_name`、`identity_unverified`、`identity_conflict` 的论文保留在待核验/探索池，不发送给 consumer。
5. 先运行 dry-run 报告，统计：
   - 候选召回数
   - OpenAlex 精确返回数 / 标题核验通过数
   - verified top org / university / lab / author / project contributor 数量
   - ambiguous 被拒绝数量（例如 Wei-Ming Chen）
   - 需要 LLM 分析的最终候选数量与 token 预算
6. 未经确认不删除未选中的论文元数据；PENDING 任务保持不消费或在实现时增加显式 `screened_out` 状态，不标成 EXCLUDE。

### 6.4 现有 `MAX_PAPERS_PER_TRIGGER` / cooldown 说明

- `MAX_PAPERS_PER_TRIGGER=10` 只是 `.env.local.example` 的示例配置，不是系统技术上限；不设置表示单次触发可由队列自然排空。
- `QUOTA_COOLDOWN` 默认 5h10m 是旧 Codex quota 逻辑；当前 `LLM_HARNESS=opencode` 下需要按实际 provider 配额重新评估。
- 在 9,622 个 May 任务前，建议先完成元数据预筛，而不是单纯把 `MAX_PAPERS_PER_TRIGGER` 放大后全量跑 LLM。

---

## 7. 数据模型与发布字段

### 7.1 Registry 文件（版本化）

```text
registries/
  authors.json
  organizations.json
  labs.json
  projects.json
  manifest.json       # snapshot_id / generated_at / sources / counts
```

- 生成脚本：`scripts/build_registries.py`（复用/扩展现有 `scripts/build_trusted_entities.py`）
- 支持 OpenAlex + GitHub API 自动生成；种子项目/作者可放 `registries/seeds/*.json`，但所有条目仍记录 provenance。
- Registry 文件须可回滚；每次评分记录 `registry_snapshot_id`。

### 7.2 持久化评分（建议）

新增质量排序结果表（可在确认方案后做 schema v6 迁移，先备份 DB）：

```sql
quality_rankings (
  arxiv_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  quality_rule_version TEXT NOT NULL,
  registry_snapshot_id TEXT NOT NULL,
  quality_score REAL,
  coverage REAL,
  components_json TEXT NOT NULL,
  tags_json TEXT NOT NULL,
  computed_at_ms INTEGER NOT NULL,
  PRIMARY KEY (arxiv_id, version, quality_rule_version, registry_snapshot_id)
)
```

若不想立即改 schema，V1 可先用 `schema_meta` 或发布时计算并附在 JSONL；但为了 May 回填筛选、可复现排序和后续重跑，**推荐持久化**，并按仓库规则先备份和迁移。

### 7.3 发布 JSONL 新增字段

保持现有字段兼容，新增可选字段：

```json
{
  "quality_score": 82.5,
  "quality_coverage": 0.8,
  "quality_rule_version": "v1",
  "quality_components": {},
  "quality_tags": ["trusted_author", "trusted_project"],
  "registry_matches": {
    "authors": ["Tri Dao"],
    "organizations": ["Princeton University"],
    "labs": [],
    "projects": ["flash-attention"]
  },
  "engineering_evidence": {
    "github_repos": ["Dao-AILab/flash-attention"],
    "verified": true
  }
}
```

原有 `relevance_score`、`base_relevance_score`、`trusted_relevance_boost`、`trusted_author_matches`、`trusted_institution_matches` 保留兼容；质量分不覆盖模型 `relevance_score`。

---

## 8. 配置建议

```env
# 触发质量排序/过滤模块
QUALITY_RANKING_ENABLED=1

# Registry 目录与规则版本
QUALITY_RANKING_REGISTRY_DIR=registries
QUALITY_RANKING_RULE_VERSION=v1

# 缺失数据处理
QUALITY_RANKING_MIN_COVERAGE=0.55

# 身份核验与 curated 强过滤
QUALITY_IDENTITY_RESOLUTION_ENABLED=1
QUALITY_IDENTITY_SOURCE=openalex_work
QUALITY_REQUIRE_VERIFIED_IDENTITY=1
QUALITY_CURATED_ONLY=1
QUALITY_REQUIRE_TOP_ORG_OR_VERIFIED_AUTHOR=1

# 探索池单独开关，默认关闭（不混入主列表）
QUALITY_DISCOVERY_ENABLED=0
QUALITY_DISCOVERY_RATIO=0.15

# 排序阈值（仅在 identity_verified 且 curated 后生效）
QUALITY_RANKING_MIN_SCORE=60

# 仅当 Stage B LLM 质量评审启用时需要
QUALITY_RANKING_LLM_ENABLED=0  # 先默认关闭，避免额外成本

# Semantic Scholar 身份补充（独立 enricher 进程，不阻塞主链路）
IDENTITY_ENRICHER_ENABLED=1
IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED=1
SEMANTIC_SCHOLAR_MIN_INTERVAL_MS=3000
SEMANTIC_SCHOLAR_MAX_ATTEMPTS=3
```

将 `RETENTION_DAYS=365` 与 `CLEANUP_DRY_RUN` 保持独立，不在本方案中自动切换 live 清理。

---

## 9. 实施阶段与验收

### 阶段 0：冻结与备份（当前）
- 所有 timer 已 paused；`arxiv-api`/`arxiv-web` 保持 active。
- 9,622 个 May PENDING job 保留。
- 启动实现前再次备份 `var/store.sqlite3`，记录磁盘余量（当前约 1.3G）。

### 阶段 1：Registry v1
- 扩展 OpenAlex trusted entities，并加入 2025 顶会 seed（focus venues：OSDI/SOSP/EuroSys/ASPLOS/ISCA/MICRO/HPCA/MLSys/NSDI/ATC/SC/PPoPP/CGO/PLDI/NeurIPS/ICML/ICLR/ACL/EMNLP；按 first/last author、>=2 篇论文和 Project Registry 分层）。
- 自动抓取 GitHub 种子项目 contributors/maintainers → Project Registry。
- 生成 Organization / University / Lab Registry（从 2025 顶会 authorships.institutions + 显式大厂/高校/实验室清单 + 项目 owners）。
- 输出 seed 的批量校验报告：author ID 去重/歧义、venue 来源、年份、机构 ID、project contributor 映射；2025 seed 不允许直接按姓名进入 curated。
- 消歧/重名策略和 snapshot id；建立 `ambiguous_author_name` 名单（包括 `Wei-Ming Chen`）。
- 实现 OpenAlex Work DOI/arXiv 精确身份解析缓存（标题核验、author.id、institution.id、raw affiliation）。
- 设计并实现独立的 `identity_enricher` 队列/进程：Semantic Scholar 只作为异步补充 provider，带独立限速/退避/缓存/熔断，不阻塞 API、consumer、publisher。
- 验收：Wei-Ming Chen 等同名条目不进入 curated；对 May 9,666 篇输出精确身份核验 dry-run，统计 resolved / unverified / ambiguous / conflict；人工抽查 50 个匹配；S2 持续 429 时主链路仍正常完成且未核验结果不被误标为 verified。

### 阶段 2：评分引擎
- 独立 `quality/ranking` 模块与纯函数测试。
- 实现 7 维度、权重、coverage、tags；
- 缺信息输出 `unknown`，不调用 LLM 猜实验；
- 可选 Stage B LLM 先关闭，用现有 payload + 规则计算工程/可复现/venue；工程创新/实验可信度暂 unknown，或经用户批准后小批量试评。

### 阶段 3：May 回填筛选试跑
- Dry-run 统计候选数量、匹配分布、预算；
- 用户审阅后才决定是否 consume 哪些候选及是否启用额外 LLM；
- 不删除非候选论文元数据。

### 阶段 4：发布与 UI
- JSONL 输出质量分、identity_resolution、curated、org/lab/author/project 标签与匹配来源；
- 默认页面只展示 curated；探索池仅显式开启后单独显示；
- UI 筛选 chip：大机构/大公司、高校/实验室、知名作者、可信项目/工程成果；探索标签默认不混入；
- 保持 plaintext 发布，不做 digest cutover；
- 更新 `docs/GUIDE*.md` 和相关测试。

### 阶段 5：按月回填 June–December
- 复用阶段 3 的筛选流程按月执行；
- 每批前备份、跑 dry-run、检查磁盘/LLM 预算，再决定是否扩大；
- 暂不自动把全量 9,622 任务直接送 LLM。

---

## 10. 已确定策略与剩余风险

1. **重名/同名作者（已采用方案）**
   - 姓名只做候选召回，不作为最终身份；用 OpenAlex Work 的 DOI/arXiv 精确 Work、标题核验、`author.id` 消歧。
   - `Wei-Ming Chen` 等 ambiguous 姓名不得进入 curated；只有精确 author.id 命中 Registry 才可信。
   - 剩余风险：部分新论文 OpenAlex 尚未索引或缺少 institutions；这类论文输出 `identity_unverified`，默认排除出 curated，不冒险猜测。

2. **机构和实验室归属（已采用方案）**
   - 只使用论文级 OpenAlex `authorships.institutions` 或 `raw_affiliation_strings` 精确别名；缺失标 unknown。
   - 不用作者 profile 的机构替代论文机构。

3. **“实际工程成果”的界定**
   - V1 接受 GitHub 仓库可访问/非 archived/活动状态、Project Registry 核心贡献者/维护者、摘要/comments 中显式 GitHub URL；
   - 关闭没有公开证据的闭源成果，避免不可验证推断。

4. **探索池**
   - 默认关闭且不混入主列表；不再默认保留 15%–20% 未知来源论文。
   - 如以后开启，独立列表/独立标签展示，不得冒用 curated 标签。

5. **存储与 API 配额**
   - 当前根分区约剩 1.3G；OpenAlex 查询按候选集批量/缓存，不无差别扫全量。
   - 首轮先对 May 回填做 dry-run，确认最终 curated 数量后再恢复 consumer timer。

6. **质量评审 LLM**
   - V1 仍默认关闭质量评审 LLM；工程创新/实验可信度缺失时标 unknown；先用 Rule + Registry + 证据跑通，再决定小批量校准。

## 11. 推荐的最小落地方案（供审阅）

先做 V1，不立即全量 LLM：

1. 冻结 consumer，保留 9,622 PENDING。
2. 生成 Author/Organization/Lab/Project Registry v1（OpenAlex + GitHub 种子项目），并标记同名 ambiguous 作者（含 `Wei-Ming Chen`）。
3. 新增独立 `quality/ranking` 模块及 OpenAlex 论文身份解析缓存，输出 `identity_resolution`、`curated`、`quality_score`、`coverage`、`components`、`tags`、`registry_matches`，不改变 `relevance_score` / `decision`。
4. 对 May 9,666 篇做 metadata 候选召回 + OpenAlex Work 精确身份核验 dry-run，输出 curated 候选、unverified、ambiguous、conflict 数量和预算统计。
5. 只对通过强过滤的 curated 候选运行 consumer LLM 分析；未核验/探索池论文保持 PENDING 不消费。
6. 发布结果默认只展示 curated；探索池单独开关默认关闭。确认效果后再恢复自动化 timer，并按月分批回填。

---

*本文件仅为方案审阅稿，未实施代码、未修改生产配置、未消费 PENDING 任务。*

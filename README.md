# Quake360 — IPTV 组播地址自动采集与监控系统

当前版本：**v1.2.7**（版本号在 `VERSION` 文件，发版时递增）

基于 Flask + APScheduler + Quake(360) API 的组播（udpxy）IP 自动抓取、拉流验证、断流/卡顿检测与 Web 管理界面（宝塔风格主题）。Docker 镜像 `ken01982/quake360`，可一键部署于 NAS、云服务器或局域网，部署零手动命令。

## 功能

- **自动采集**：按 `[sources]` 配置的多套 Quake 360 查询语法，定时从 Quake 抓取各地区 udpxy / 酒店设备 / 直播代理等资产，拼接播放地址。
- **采集后自动流水线**（默认开，配置页可关）：自动/手动采集后依次自动全量验证、断流检测、清理卡顿/断流，再把剩余有效地址中速度最快的前 10 个自动加入扫描任务（重复自动跳过）。
- **拉流验证与测速**：aiohttp 并发拉流，快速首包检测 + 持续拉流测速。
- **断流 / 卡顿检测**：对地址列表中的有效地址持续拉流，区分 **有效 / 断流 / 卡顿**：平均码率低于 `slow_kbps`、相邻数据块停顿超过 `stall_seconds`（默认 3 秒，之后恢复判卡顿、无数据判断流）、TS 同步字节/内容校验识别 HTML 错误页等假流（非 TS 二进制格式保守放行不误杀）；m3u8 拉第一个分片实测；判坏的间隔 2 秒复测一次、两次都坏才定性，并发 20 减少抢带宽误判。酒店设备根记录会抽样其名下频道实测，但不逐条检测频道明细，避免工作量膨胀。
- **Web 管理界面**：
  - 有效地址列表，支持按地区 / 类型筛选、排序
  - 复制**完整播放地址**（如 `http://ip:port/udp/组播ID:端口`）
  - 调用 PotPlayer 播放（`potplayer://` 协议）
  - 一键导出 M3U / TXT
  - 清理断流 / 卡顿地址、在线编辑配置、历史存档与日志查看
- **节点自动切换**（默认开，配置页可关/改间隔）：后台每 5 分钟检测各分组已选节点，挂了/卡顿自动切到同组最快可用备用（综合健康分+延迟），播放地址不变；面板底部可看最近切换记录。
- **节点分组按省份+运营商统一**：节点面板分组不再按城市分，广东省梅州市中国电信、广东汕尾电信等统一归为「广东电信」（四川省成都市中国电信→「四川电信」，电信/联通/移动/广电等同理；解析不出省份+运营商的保持原分组名不合并）。播放器整套地址只放一套 `/udp/广东电信/239...` 即可，已选失效时自动切换在全省节点池挑最快，地址不变不用重搞；节点卡片仍显示城市归属。扫描任务本身不改名，新扫描结果自动进统一分组。旧城市分组已选自动迁移到统一分组（冲突时选健康分/最近的），旧播放地址 `/udp/广东省梅州市中国电信/...` 仍映射到统一分组已选继续可播。
- **节点健康分**：地址列表展示 0-100 健康分并可排序。公式：基础 100，延迟 ≤100ms 不扣、≤300 扣10、≤800 扣25、>800 扣40、未知扣15；直播状态 valid 不扣、未检测扣10、卡顿扣30、断流扣60；连续失效每次扣10（最多40）。流水线导入前 10 与自动切换选备用都综合健康分+延迟。
- **扫描任务自动清理**（默认开）：任务连续 3 次（可配）扫描无有效节点自动禁用（保留可恢复）；刚导入还没扫过的不会被禁用。
- **新版本检测**：登录后顶栏自动检测 GitHub 最新 VERSION（缓存 6 小时，失败静默），有新版提示拉镜像升级。
- **配置备份/恢复**：配置页一键导出备份 zip（主配置+扫描任务配置+组播ID+选中节点，不含会话密钥；含 API Key 与密码哈希，妥善保管），导入恢复前自动备份当前配置。
- **日志大小上限**：运行日志 `data/app.log` 与扫描日志 `data/ipscan/scanner.log` 各自受配置页「通用设置 · 日志大小上限（MB）」控制（默认 10MB，`general.log_max_mb`）；写入时检查，达到上限自动删除旧日志、保留最新一半（对齐行首），不生成 `.1` 轮转备份（旧备份启动时清理），保存后立即生效、无需重启，清理后继续正常写入。
- **节点面板与扫描（整合 ipscan）**：顶栏一层导航「地址列表 / 节点面板 / 历史 / 配置 / 日志」——节点选择/测速/整套组播ID在「节点面板」，扫描任务、工具箱（酒店频道查询等）、系统概览并入「配置」页 TAB（通用设置含扫描间隔与改密），扫描日志并入「日志」页 TAB；播放重定向 `/udp/<分组>/<频道>`、`/hls/<分组>/<路径>` 与 Quake360 共用 6605 端口（原 ipscan 播放地址只需把端口 6603 改为 6605）。登录与 Token 激活共用一套，不用二次登录；扫描器后台线程随容器启动（`ENABLE_SCANNER=0` 可关）。

## 目录结构

```
app.py              启动入口（绑定 0.0.0.0:6605，初始化数据库/令牌/调度器）
config.ini          示例配置（密码留空=初始密码；Docker 实际配置生成在 data/config.ini）
netguard.py         出网安全护栏（SSRF 公网校验、重定向逐跳校验、响应体上限）
config_manager.py   配置读写与表单校验
db.py               SQLite 管理（ips / daily_log 两表）
tasks.py            采集 / 验证 / 断流检测 / 清理任务编排
validator.py        拉流验证与持续码率测量
quake_scraper.py    Quake 360 API 封装与酒店频道接口解析
token_auth.py       服务器级 Token 激活闸门（详见下文「首次启动」）
scheduler_setup.py  APScheduler 调度
update_check.py     新版本检测（GitHub VERSION，缓存 6 小时）
backup.py           配置备份/恢复 zip（防 zip-slip，恢复前自动备份）
log_handler.py      日志大小上限清理（超限删旧保留最新一半）
ipscan_panel.py     节点面板/扫描整合模块（内部 API 蓝图 /ipscan + 播放重定向 /udp、/hls）
scanner.py          IP扫描引擎（后台线程，写锁与面板共用）
组播ID/              组播ID种子文件（首次启动拷入 data/ipscan/组播ID/）
templates/ static/  前端页面与静态资源
Dockerfile          Docker 构建（非 root 运行，入口脚本自动修正 data 权限）
entrypoint.sh       容器入口：修正 data 卷权限后降权启动
VERSION             版本号（当前 v1.2.7，页面页脚同步显示）
docker-compose.yml  一键运行
.github/workflows/  推送 GitHub 后自动构建镜像到 GHCR / Docker Hub
```

## 方式一：Docker Compose（最简单）

```bash
services:
  iptv-monitor:
    image: ken01982/quake360:latest
    container_name: quake360
    ports:
      - "6605:6605"
    environment:
      - TZ=Asia/Shanghai
    volumes:
      - /vol1/1000/docker/quake360/data:/app/data
    restart: unless-stopped

# 浏览器访问 http://<服务器IP>:6605        ← 公开节点面板（查看/选节点，无需登录）
# 后台登录 http://<服务器IP>:6605/admin.php  ← 登录后进地址列表 /admin
```

数据持久化在 `./data`：`config.ini`（首次启动自动生成）、`iptv.db`、`.secret_key`、令牌状态与 `archive/` 存档；IP扫描数据隔离在 `data/ipscan/`（其 `config.ini`、节点文件、`scanner.log`、`组播ID/`），容器重建不丢。镜像内不含 `config.ini`/`.secret_key`（`.dockerignore` 已排除），密码哈希与 API Key 不会进公开镜像。

> **旧版升级注意**：新版配置改存 `data/config.ini`。从旧镜像升级前，请先把旧容器里的 `/app/config.ini` 拷到宿主机 `data/` 目录（`docker cp iptv-monitor:/app/config.ini ./data/config.ini`），否则会生成默认配置（初始密码 123456、API Key 为空）。

容器启动时会自动修正 `data` 目录权限并降权运行，宿主机不用做任何手动操作。

> **时区**：镜像已内置中国时区（`TZ=Asia/Shanghai`），日志、面板显示时间与定时任务（采集/验证/Token 每日校验的整点）都按北京时间走；compose 示例也显式写了 `TZ=Asia/Shanghai`，照抄即可，不用再改。本地直接运行（`run.sh`/`run.bat`）未设 `TZ` 时程序也会默认北京时间。

## 访问路径

- `/`：公开节点面板，无需登录，只可查看、选节点、测速、看整套ID；清除已选需登录。顶栏「节点面板」为 `/panel`（登录后完整面板，未登录同公开面板）。
- `/admin.php`：后台登录页（旧 `/login` 自动跳转到这里）。
- `/admin`：登录后的地址列表；顶栏一层导航为地址列表 / 节点面板 / 历史 / 配置 / 日志。配置页 TAB：通用设置（扫描间隔、改密等）/ Quake API / 搜索来源 / 地区与组播ID / 扫描任务 / 工具箱 / 系统概览 / 备份恢复（`/config?tab=tasks` 等定位）；日志页 TAB：运行日志 / 扫描日志（`/logs?tab=scan`）。历史/配置/日志全部需登录。
- 旧地址兼容：`/ipscan/`→配置·系统概览、`/ipscan/panel`→`/panel`、`/ipscan/tasks`→配置·扫描任务、`/ipscan/tools`→配置·工具箱、`/ipscan/config`→配置·通用设置、`/ipscan/log`→日志·扫描日志，均 302 跳转书签不失效；内部 API 仍在 `/ipscan/api/*`。

## 首次启动与 Token 激活

本系统带**服务器级 Token 激活**机制（防止未授权部署）：

1. 首次启动后，访问任何页面都会被重定向到 `/activate`。
2. 在 `config.ini` 的 `token_url` 指向的远端文件内容，即为当前授权令牌；将其填入 `/activate` 完成**一次性激活**。
3. 激活后用初始密码 `123456` 登录，系统会强制要求先改成至少 8 位的新密码，改完才能访问其它页面（任意设备，无需再次激活）。
4. 每天 0:00 会自动校验远端令牌是否变化；一旦变化则作废并要求重新激活，并使所有已登录会话失效。

> 令牌地址由 `general.token_url` 配置（默认值见 `config_manager.py` 的 `DEFAULT_CONFIG`）。该机制用于授权/远程停用控制，不应被视为唯一的安全边界——请配合下方「安全建议」部署。

## 方式二：手动构建 / 运行

```bash
docker build -t quake360 .
docker run -d -p 6605:6605 -v "$PWD/data:/app/data" --name quake360 quake360
```

Linux 云服务器也可直接用 `run.sh`（自动建虚拟环境并安装依赖后启动）。

## 方式三：GitHub Actions 自动打包镜像（GHCR + Docker Hub）

1. 把本仓库推送到 GitHub（`git push` 到 `main` 分支或打 `vX.Y.Z` 标签）。
2. 工作流 `.github/workflows/docker-image.yml` 会自动构建镜像并**同时推送**到两个 registry：
   - **GitHub Container Registry**：`ghcr.io/ldpc520/quake360`
   - **Docker Hub**：`docker.io/ken01982/quake360`
3. 首次使用需配置：
   - 仓库 **Settings → Actions → General → Workflow permissions** 勾选 `Read and write permissions`（用于推送 GHCR）。
   - 仓库 **Settings → Secrets and variables → Actions → Repository secrets** 新增两个密钥：
     - `DOCKERHUB_USERNAME`：你的 Docker Hub 用户名
     - `DOCKERHUB_TOKEN`：Docker Hub 的 Access Token（在 hub.docker.com → Account Settings → Security 生成，不要用密码）
4. 拉取运行（任选其一）：
   ```bash
   # 从 GHCR
   docker pull ghcr.io/ldpc520/quake360:latest
   docker run -d -p 6605:6605 -v "$PWD/data:/app/data" ghcr.io/ldpc520/quake360:latest

   # 从 Docker Hub
   docker pull ken01982/quake360:latest
   docker run -d -p 6605:6605 -v "$PWD/data:/app/data" ken01982/quake360:latest
   ```

## 配置说明（config.ini）

配置文件由程序首次运行时自动生成：Docker 部署生成在 `data/config.ini`，本地运行用项目根 `config.ini`（示例，密码留空）。也可用环境变量 `CONFIG_PATH` 指定路径。主要配置项：

| 配置项 | 位置 | 说明 |
|---|---|---|
| `password` | `[general]` | Web 登录密码，留空=初始密码 `123456`，首次登录强制改成至少 8 位；保存后以哈希存储 |
| `bind_host` | `[general]` | 监听地址。`0.0.0.0` 监听所有网卡（云/局域网可访问）；仅本机访问改回 `127.0.0.1` |
| `token_url` | `[general]` | 服务器级授权令牌文件地址（见「首次启动」） |
| `auto_scrape` | `[general]` | `true` 开启每日定时采集；`false` 仅手动采集，节省 Quake API 积分 |
| `auto_pipeline` | `[general]` | `true`（默认）采集后自动验证+断流检测+清理卡顿/断流+导入最快 10 个到扫描任务；`false` 只采集 |
| `scrape_times_per_day` | `[general]` | 每天采集次数，平均分配到 24 小时 |
| `validate_hours` | `[general]` | 每日全量验证的整点（逗号分隔，如 `3`） |
| `validate_timeout` | `[general]` | 单条拉流验证超时（秒，默认 8） |
| `measure_seconds` | `[general]` | 断流/卡顿检测持续拉流秒数（默认 30） |
| `slow_kbps` | `[general]` | 卡顿判定码率阈值 Kbps（默认 800；SD≈1000–2000，HD≈4000–8000） |
| `stall_seconds` | `[general]` | 停顿判定阈值秒数（默认 3）：拉流中相邻数据块间隔超过此值判卡顿，之后再无数据判断流；判坏复测一次确认 |
| `auto_failover` / `failover_interval_min` | `[general]` | 节点自动切换开关（默认开）与检测间隔分钟（默认 5） |
| `task_auto_disable` / `task_fail_threshold` | `[general]` | 扫描任务自动禁用开关（默认开）与连续失败阈值（默认 3） |
| `remove_timeout_nodes` | `[general]` | 测速超时节点移除开关（默认开）：面板测速复测仍超时的节点自动移除并禁用对应扫描任务 |
| `log_max_mb` | `[general]` | 日志大小上限 MB（默认 10，1-1024）：运行日志与扫描日志各自上限，达到自动删旧保留最新一半、无轮转备份，保存立即生效 |
| `api_key` | `[quake]` | Quake 360 的 API Key（必填，免费账户每月约 6000 次额度） |
| `service_query` | `[quake]` | 默认匹配 udpxy 的查询片段 |
| `page_size` / `max_pages` | `[quake]` | 每页条数（≤50）/ 翻页数 |
| `search_window_months` | `[quake]` | 仅返回该时间窗口内的资产（0 = 不限制） |
| `quota_precheck` | `[quake]` | 采集前自动检查 Quake 剩余额度，不足时跳过并告警 |
| `[regions]` | — | `省份关键词 = 组播ID:端口`，末尾可加 `| true/false` 控制是否参与采集 |
| `[sources]` | — | 多套 Quake 搜索语法：`来源名 = 类型 | 查询语句 | 频道列表接口模板(可选) | 是否启用`。类型取值：`组播 | 酒店 | 直播代理 | 代理`；查询支持 `{province}` 等占位符，按 `[regions]` 省份逐个替换搜索 |

> 配置可在 Web 界面「配置」页在线修改并保存，无需手动编辑文件。

## 安全建议

- 初始密码 `123456` 首次登录会被强制修改（至少 8 位）；登录连续失败 5 次同 IP 锁定 5 分钟。
- 若部署在公网，`bind_host` 建议设为 `127.0.0.1` 并配合 Nginx/Caddy 反向代理 + HTTPS + 访问认证；或在云安全组 / 防火墙仅放行可信 IP。HTTPS 下会话 Cookie 自动带 Secure（也可设环境变量 `FLASK_COOKIE_SECURE=1` 强制）。
- 默认 `bind_host = 0.0.0.0` 会监听所有网卡，请确保已改强密码。
- `data/config.ini` 含密码哈希与 `api_key` 等敏感信息，不要提交到版本库或打包进镜像（`.dockerignore` 已排除 `config.ini`/`.secret_key`）。
- 采集/验证的出网请求只允许公网 http/https 地址，私网/回环/保留地址与重定向到内网都会被拦截。

## IP扫描数据迁移（旧 ipscan 用户）

把旧 ipscan 的数据拷进 `data/ipscan/` 即可接着用：旧 `config.ini`、`udp_ip_*.txt` / `hls_ip_*.txt`、`fail_count.ini`、`history_ip.txt`、`scanner.log` 直接放 `data/ipscan/`；旧 `data/` 里的已选节点文件（`udp_*.txt`、`hls_*.json` 等）也放 `data/ipscan/`；旧 `组播ID/` 文件夹放 `data/ipscan/组播ID/`。不迁移则首次启动自动生成默认扫描任务并播种自带组播ID。播放地址端口由 6603 改为 6605，路径不变。

## 注意

- 服务端口为 **6605**，反向代理 / 防火墙需放行。
- 播放依赖本地 PotPlayer（`potplayer://` 协议）。
- 数据库由程序首次运行时自动创建（`init_db`），无需预置。
- 断流/卡顿检测、每日验证、定时采集、节点自动切换均由 APScheduler 在后台调度；容器内由 gunicorn（workers=1、threads=8）运行；IP扫描器为独立后台线程（`ENABLE_SCANNER` 控制）；均可在 Web 界面手动触发。

## 更新日志
- **v1.2.7**：节点面板分组从按城市改为按省份+运营商统一分组（广东省梅州市中国电信/广东汕尾电信→「广东电信」，四川省成都市中国电信→「四川电信」；解析不了的保持原名不丢节点，节点卡片仍显示城市归属，扫描任务不改名）。播放整套地址稳定为 `/udp/广东电信/239...`，自动切换/超时移除在全省池挑最快，整套ID 直接匹配广东电信.txt；旧城市分组已选自动迁移（冲突选健康分高/最近的并记日志），旧播放地址 `/udp/广东省梅州市中国电信/...` 映射统一分组已选继续可播。HLS 同样归并。
- **v1.2.6**：系统概览 TAB 去掉底部「进入节点面板 / 查看扫描日志 / 通用设置」三个重复按钮；搜索来源等删除按钮改红色（红边红字白底、悬停红底白字，修复配置页样式权重把删除按钮刷成绿色，扫描任务/工具箱删除、清空日志一并统一）；新增日志大小上限——配置页通用设置「日志大小上限（MB）」默认 10MB（`general.log_max_mb`），运行日志与扫描日志达到上限自动删除旧日志保留最新一半、不生成轮转备份，保存立即生效。
- **v1.2.5**：导航整合——去掉「IP扫描」入口及子菜单，顶栏一层「地址列表 / 节点面板 / 历史 / 配置 / 日志」；配置页改 TAB 切换（通用设置含原系统配置的扫描间隔与改密 / Quake API / 搜索来源 / 地区与组播ID / 扫描任务 / 工具箱 / 系统概览 / 备份恢复，手机 TAB 可横向滚动）；日志页 TAB 合并运行日志与扫描日志；旧 `/ipscan/*` 页面地址 302 跳新位置对应 TAB，公开面板 `/`、登录 `/admin.php`、播放接口不变。
- **v1.2.4**：修复节点面板底部「最近自动切换」HTML 标签被转义原样显示（改模板渲染，原因显示中文卡顿/断流/超时）；手机端分组卡片复制/清除/整套ID按钮溢出边框（窄屏按钮组换行到卡片内、地址断行，公开/登录后一致）；测速超时节点直接移除——复测仍超时才删节点并禁用对应扫描任务（保留可重新启用，配置页 `remove_timeout_nodes` 默认开可关），已选节点被移除自动切同组最快可用、无可用清除已选。
- **v1.2.3**：时区校准为中国时区——Docker 镜像内置 `TZ=Asia/Shanghai`（含 `/etc/localtime`），调度器与 CronTrigger 显式 `Asia/Shanghai`，compose 示例加 `environment: TZ=Asia/Shanghai`，本地运行未设 TZ 时程序默认北京时间（Windows 无 tzset 容错）；日志/面板时间/定时整点不再差 8 小时。Quake API 查询仍用 UTC 不变。
- **v1.2.2**：七项改进——节点自动切换（定时检测已选、挂了切同组最快备用、面板看切换记录）、新版本检测提示（缓存 6 小时）、扫描任务连续失败自动禁用（可配阈值/开关）、节点健康分（列表展示排序，流水线与自动切换综合健康分+延迟）、配置备份/恢复 zip（恢复前自动备份）、镜像多架构 amd64+arm64、gunicorn 运行（workers=1 多线程）。
- **v1.2.1**：断流检测改进——停顿间隔判定（`general.stall_seconds` 默认 3 秒）、TS 同步字节/内容假流校验（非 TS 格式保守放行）、m3u8 拉第一个分片实测、判坏复测一次确认、检测并发 50→20。
- **v1.2.0**：采集后自动流水线——自动/手动采集后自动验证、断流检测、清理卡顿/断流，并把速度最快的前 10 个自动加入扫描任务；配置页可开关（`general.auto_pipeline`，默认开）。
- **v1.1.10**：复制/整套ID/清除按钮内边距收紧，大小自适应文字不偏大。
- **v1.1.9**：节点面板右上角加「后台登录」入口；复制/整套ID/清除按钮改宝塔白底绿边样式（清除红边红字，悬停反转）。
- **v1.1.8**：访问路径调整——根路径 `/` 公开节点面板（只查看/选节点/测速/整套ID，无需登录），后台登录改 `/admin.php`（旧 `/login` 自动跳转），地址列表移到 `/admin`；清除已选及其它后台仍需登录，公开选节点/测速只允许已存在节点。
- **v1.1.7**：IP扫描子菜单（仪表盘/节点面板/扫描任务…）滚动时吸顶固定，不用拉回顶部切换。
- **v1.1.6**：代理地址分组名不转码、只去空格（中文原样显示），后端选中节点匹配空格不敏感，旧带空格任务名也能播。
- **v1.1.5**：智能地址解析框改白底、工具箱 TAB 悬停改浅绿；任务名自动去空格、代理地址分组名 URL 编码，解决播放器不识别带空格地址。
- **v1.1.4**：修复节点面板绿色按钮文字看不清（改白字）；整套ID按省份+运营商自动匹配组播ID列表（如广东梅州电信→广东电信.txt），并把选中节点 ip:port 直接套进列表。
- **v1.1.3**：地址列表操作列新增「导入」按钮并支持勾选批量导入，一键把完整播放地址导入 IP扫描的扫描任务（自动识别 UDP/HLS、C 段 ±5、重复自动跳过）。
- **v1.1.2**：整合 ipscan——顶栏「IP扫描」TAB 切换，共用登录/Token，播放接口 `/udp`、`/hls` 保持根路径（端口 6603→6605），数据隔离 `data/ipscan/`。
- **v1.1.1**：界面换宝塔风格主题（宝塔绿顶栏、浅色背景、白底绿边按钮），品牌名改为 Quake360。
- **v1.1.0**：版本号起点（`VERSION` 文件 + 页面页脚显示）；全面安全与功能修复——密码/API Key 移出镜像、配置迁入 `data/` 卷、初始密码强制改密 + 登录限流、SSRF 私网拦截、空流不再判有效、采集次数恰好 N 次、任务全局互斥、配置保存不丢字段；部署零手动命令（入口自动修正 data 权限后降权运行）。

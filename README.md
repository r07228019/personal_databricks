# personal_databricks

個人 Databricks workspace 的 job 與 app 集合，以 Databricks Asset Bundle（DAB）管理、GitHub Actions 部署。整個 repo 是一個 bundle，依專案分資料夾放在 `projects/`。

## 專案

| 專案 | 內容 | 說明文件 |
|---|---|---|
| giscovery | 13 支地理資料爬蟲 → ETL / 複製 → 地理標準化（GeoParquet），含設定同步、執行紀錄（log 表）與地圖 App（`giscovery-map`） | [projects/giscovery/README.md](projects/giscovery/README.md) |

## 目錄結構

```
.
├── databricks.yml               # bundle 定義（target: prod）、跨專案共用的 variables；include 各專案的 project.yml 與 resources
├── common/                      # 跨專案共用模組：storage（Volume 寫檔）、run_log（執行紀錄）
├── tests/common/                # common 的測試
├── pytest.ini                   # testpaths 與 pythonpath（模擬 Databricks 上的 import）
├── .github/workflows/deploy.yml # push main → 測試 → bundle deploy → 同步設定表 → 部署 app
└── projects/
    └── <專案>/
        ├── README.md            # 專案說明
        ├── project.yml          # 專案專用的 bundle variables
        ├── config/              # 專案設定檔（選用）
        ├── jobs/                # job 的 notebook 與 Python 套件（notebook 所在目錄 = import 根）
        ├── apps/<app>/          # Databricks App 原始碼（選用）
        ├── resources/           # job / app 定義（*.yml，可再分一層子資料夾）
        ├── scripts/             # 專案用的工具腳本（選用）
        └── tests/               # 專案的 pytest 測試
```

## 新增專案

1. 建立 `projects/<專案>/`，照上面的結構放 `project.yml`、`jobs/`、`resources/`、`tests/`。`databricks.yml` 的 `include` 與 `pytest.ini` 的 `testpaths` 都用 glob 自動納入，不用改。
2. `pytest.ini` 的 `pythonpath` 加上 `projects/<專案>/jobs`（有 app 的話再加 `projects/<專案>/apps/<app>`），讓測試能 import 專案的套件（與 Databricks 上 notebook / app 目錄是工作目錄的行為一致）。
3. 跨專案共用的 variables（`catalog`、`log_schema`、`run_as_user`、`notification_email`）放 `databricks.yml`；只有該專案用的放 `projects/<專案>/project.yml`，名稱加專案前綴避免衝突（例如 `giscovery_schema`）。
4. Job 命名用 lowerCamelCase、不加專案前綴，以 tag `project-name: <專案>` 區分。bundle 的 resource key 在整個 repo 內不可重複。
5. 只給單一專案用的程式放專案的 `jobs/`；確定有第二個專案要用時才移到 `common/`。
6. Databricks App 放 `projects/<專案>/apps/<app>/`（含 `app.yaml`、`requirements.txt`），在 `resources/` 定義 app resource 並設 `lifecycle.started: true`（否則第一次部署建立的 app 是停止狀態）；`bundle deploy` 只上傳程式、不會讓執行中的 app 換成新版，所以要在 `.github/workflows/deploy.yml` 的 `deploy` job 加一步 `databricks bundle run <app resource key>`（[說明](https://docs.databricks.com/aws/en/dev-tools/bundles/resources#apps)）。app 讀寫的 UC 資源用 app resource 宣告，部署時會自動授權給 app 的 service principal。
7. 專案若需要額外的部署步驟（例如 giscovery 部署後要跑 `updateGiscoveryConfig`），加在 `.github/workflows/deploy.yml` 的 `deploy` job 最後。

## 本機開發

```bash
# 單元測試（不需要 Databricks）；套件清單與 .github/workflows/deploy.yml 的 test job 相同
# rustgis 需要 Python 3.12 以上；沒裝的話 RustGIS 相關測試會 skip
pip install pytest requests pandas beautifulsoup4 paramiko rustgis==0.8.0 pyarrow shapely==2.2.0 fastapi==0.168.0 httpx
pytest

# 驗證 / 預覽 / 部署 / 執行（profile 由 ~/.databrickscfg 決定）
databricks bundle validate -t prod -p personal
databricks bundle plan     -t prod -p personal
databricks bundle deploy   -t prod -p personal
databricks bundle run updateGiscoveryConfig -t prod -p personal
databricks bundle run giscoveryMap -t prod -p personal   # 讓 app 換成剛上傳的程式
databricks bundle run cathayATM -t prod -p personal
```

`pytest.ini` 的 `pythonpath` 模擬 Databricks 上的 import 行為（repo 根目錄 + 各專案的 `jobs/` + 各 app 目錄）；新增專案或 app 時記得加進去。

### notebook 如何 import `common`

bundle 部署的位置（`.bundle/personal_databricks/prod/files`）是一般 workspace 資料夾，不是 Git folder，Databricks 只會自動把 notebook 所在目錄加進 `sys.path`，不會加 repo 根目錄（[官方說明](https://docs.databricks.com/aws/en/files/workspace-modules)）。

所以凡是要 import `common` 的 notebook，都要有 job parameter `repo_root`（預設 `${workspace.file_path}`），並在第一個程式 cell 把它加進 `sys.path`；`repo_root` 空白時改由 notebook 位置往上推算（`projects/<專案>/jobs/` 往上三層）。現有做法見 `projects/giscovery/jobs/run_crawler.py`，新增 job 時比照辦理。

## 部署（GitHub Actions）

`.github/workflows/deploy.yml` 對應原本 Azure DevOps Classic Release「[Old] Lab Deploy」的流程：

| Release 步驟 | GitHub Actions |
|---|---|
| Python / Databricks CLI 環境確認 | `databricks/setup-cli` 固定 `DATABRICKS_CLI_VERSION` |
| Auth（SP 換 OAuth token 寫 `.databrickscfg`） | 改用 GitHub Secrets `DATABRICKS_HOST` / `DATABRICKS_TOKEN`（個人帳號 PAT），CLI 直接讀環境變數 |
| Substitute（sed 置換 `<CDL_*>` 佔位符） | 不需要：host 不寫在 `databricks.yml`，`run_as` 與通知信箱由 `${workspace.current_user}` 推得 |
| Validate / Deploy `--force-lock` | 相同 |
| Check Deploy（`workspace list`） | 相同，路徑改由 `bundle summary` 取得 |
| Clean up | 不需要（runner 用完即丟） |
| （新增）Sync Config | `bundle run updateGiscoveryConfig` 並等它跑完，把 jsonl 同步到 Delta 設定表；job 失敗、被取消或逾時，整個部署就算失敗 |
| （新增）Deploy Apps | `bundle run giscoveryMap`：用剛上傳的程式建立新的 app deployment 並等它啟動（`bundle deploy` 不會更新執行中的 app） |

觸發條件：push 到 `main`（或手動 `workflow_dispatch`）。先跑 `test` job（`projects/giscovery/scripts/gen_crawler_jobs.py --check` + pytest），通過才 `deploy`；`deploy` 最後同步設定表、部署 app，都成功才算部署成功。

需要在 GitHub repo 設定的 secrets（Settings → Secrets and variables → Actions，environment `prod`）：

| Secret | 值 |
|---|---|
| `DATABRICKS_HOST` | workspace URL，例如 `https://dbc-xxxx.cloud.databricks.com` |
| `DATABRICKS_TOKEN` | 以部署者帳號建立的 personal access token |

部署後的 bundle 根目錄在 `/Workspace/Users/<user>/.bundle/personal_databricks/prod`，job 以部署者本人（`run_as`）執行。


## 參考

- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Bundle authentication](https://docs.databricks.com/aws/en/dev-tools/bundles/authentication)
- [Run a CI/CD workflow with a bundle and GitHub Actions](https://docs.databricks.com/aws/en/dev-tools/bundles/ci-cd-bundles)
- 原始爬蟲專案：[app-aws-crawler](https://dev.azure.com/cfhclouddevops/D.tech-GIS2.0/_git/app-aws-crawler)

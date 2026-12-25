# @local/dsh-internet-viewer

多渠道联网搜索与网页阅读工具包 —— DeepSeek Harness（DSH）Host 平面插件，无客户端 UI。

## 功能

| 工具 | 作用 |
|---|---|
| `bing_search` | 浏览器式抓取 cn.bing.com：编号结果、结构化 status（ok / filler / empty / rate_limited / error）、related_searches、图片/新闻模式、会话熔断、短 TTL 查询缓存 |
| `bing_open` | 按 url / index / search_id+index 读全文；JS 空壳、拦截页、验证码检测；GitHub blob 自动转 raw；百度/搜狗/360 搜索结果页干净解析 |
| `csdn_search` | CSDN 站内检索（so.csdn.net JSON API，无 key）：博客/资源双类型、作者、日期、阅读/评论统计、相关标签；WAF 风控识别为 captcha |
| `ddg_search` | DuckDuckGo html/lite 端点，与必应基础设施独立的第二通道 |
| `github_search` | GitHub REST API（repositories / issues / users），可选 `GITHUB_TOKEN` |
| `code_search` | grep.app 行级代码检索 |
| `http_request` | 原始 HTTP 探针（JSON API、manifest、端点调试） |
| `archive_lookup` | Wayback Machine CDX 时间线 + 可选快照正文 |

所有搜索工具共享 `search_id + index` 契约，可交给 `bing_open` 打开结果全文；查询带有中英混合词门控（词级 overlap 判定），用于识别首词劫持或反爬填充结果。

## 文件结构

- `internet-viewer.cjs` —— 插件本体（CJS：`module.exports = { name: 'tool-internet-viewer', inject: ['tools','systemPrompt'], apply }`），额外导出纯函数供测试。
- `cordis.patch.yml` —— bundle patch：插入 `tool-internet-viewer` 插件行。
- `icon.svg` —— 插件图标（放大镜 + 搜索结果行）。
- `package.json` —— DSH bundle 清单，声明 `dsh.bundle.patch`、入口和图标。

## 环境要求

- DeepSeek Harness：`engines.dsh: ^0.3.0-rc.1`
- 通过 DSH 插件管理器以本地 link 方式安装：

```bash
git clone https://github.com/aaa33839917/dsh-internet-viewer.git
# 在 DSH 插件管理器的“安装插件”输入：
# link:/absolute/path/to/dsh-internet-viewer
```

## License

[MIT](./LICENSE)

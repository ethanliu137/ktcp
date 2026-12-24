# kHTTPd 效能分析與改進

kHTTPd 是在 Linux kernel 中實作的 HTTP server。本專案以 [sysprog21/khttpd](https://github.com/sysprog21/khttpd) 為基礎，將 thread-per-connection 的 kthread 模型改為 CMWQ，加入 directory listing、MIME type 與 deflate 壓縮，再以 ftrace 找出瓶頸，用 response cache 與 scatter-gather I/O 改進。

**整體吞吐量約為原本的 3.1 倍（61,013 → 190,077 req/s）。**

## 專案技術

- **語言與環境：** C、Linux kernel module
- **Kernel API：** CMWQ、RCU、spinlock、hashtable / jhash、Crypto API
- **網路：** kernel socket、HTTP/1.1 keep-alive、chunked encoding、kvec
- **分析工具：** ftrace（function_graph）、htstress

## 設計目標

- **改善連線處理模型：** 把 thread-per-connection 改成 CMWQ
- **模擬真實伺服器：** 加入 directory listing、MIME type 與 deflate 壓縮
- **找出瓶頸並解決：** 以 ftrace 量測，再用 cache 與 scatter-gather I/O 改進
- **管理閒置連線：** 以 timer 關閉逾時連線，並處理 race condition

## 1. 從 kthread 改為 CMWQ

原本每 accept 一條連線就建立一個 kthread，連線結束時銷毀。大量連線湧入時，系統會把時間花在建立與結束 kthread，thread 數量也隨連線數成長。

改進後：

1. daemon 以 `create_work()` 把連線包成 work
2. 以 `queue_work()` 放進 workqueue，交給 CMWQ 的 worker pool 執行
3. `work_struct` 與連線資訊放在同一個 `http_request`，執行時以 `container_of` 取回
4. 以 `daemon_list` 追蹤所有 work，卸載模組時釋放資源

最晚完成的請求從約 2.2 秒降到 1 ms 內。

## 2. 目錄列表與檔案傳輸

- **Directory listing：** 以 `iterate_dir()` 走訪目錄，每個檔名包成一列超連結；讀完前無法得知總長度，因此使用 chunked transfer encoding
- **MIME type：** 依副檔名對照表填入 `Content-Type`，查不到時使用 `text/plain`
- **HTTP 壓縮：** 以 kernel Crypto API 進行 deflate 壓縮，`http_parser.c` 由 75,626 bytes 降到 19,247 bytes

## 3. 使用 ftrace 找出瓶頸

以 `function_graph` 追蹤一次目錄請求：

| 階段 | 時間 |
|---|---:|
| `filp_open`（開啟目錄） | 13.2 µs |
| 送出 HTTP header | 82.5 µs |
| 送出 HTML 開頭 | 29.6 µs |
| **`iterate_dir`（含逐項送出）** | **249.8 µs** |
| 送出結尾與 `filp_close` | 8.8 µs |
| 其他 | 23.0 µs |
| 整個請求 | 406.9 µs |

`iterate_dir` 約佔 61%。時間不是花在讀目錄，而是每處理一個項目就呼叫一次 `kernel_sendmsg`，單次約 26–28 µs。

## 4. Response cache 與 RCU

- 以 256 個 bucket 的 hash table 保存回應，用 `jhash(url)` 決定位置
- 查詢使用 RCU：讀多寫少，讀者之間不必搶 lock
- 插入使用 `hash_lock`：檢查重複與插入在同一把 lock 內完成
- 60 秒沒被存取就由 timer 清除

## 5. Scatter-gather I/O

走訪目錄時先收集所有 HTML 片段，再把位址與長度記錄到 `kvec` 陣列，每累積 32 段呼叫一次 `kernel_sendmsg()`。若只送出部分資料，則從未送完的位置繼續。

| 單次目錄請求（ftrace） | 改進前 | cache 未命中 | cache 命中 |
|---|---:|---:|---:|
| 整個請求 | 406.9 µs | 57.2 µs | 7.6 µs |
| `iterate_dir` | 249.8 µs | 24.5 µs | 略過 |
| 送出 | 逐項送出 | 17.3 µs | 5.7 µs |

| 壓力測試（50 萬次請求） | 改進前 | 加入 cache 與 SG |
|---|---:|---:|
| 總時間 | 5.589 s | 2.494 s |
| 吞吐量 | 89,465 req/s | 200,487 req/s |

## 6. Timer 與 race condition

以 min-heap 管理所有 timer，新增、刪除、更新皆為 O(log n)。連線閒置 15 秒、cache 60 秒未存取即清除。

| 情境 | 處理方式 |
|---|---|
| 兩個 worker 同時新增，寫入同一格 | 讀取 `nalloc` 到寫入在同一把 lock 內完成 |
| `krealloc` 擴大 heap 時，有人在存取舊陣列 | resize 也在 lock 內 |
| swap 時被插入打斷，`pos` 與實際位置不符 | 所有調整 heap 的操作都持有 lock |
| refresh 一個剛到期並釋放的 timer | lock 內清除 owner，refresh 先檢查是否為 NULL |

## 整體成果

| htstress，50 萬次請求 | 原始 kthread | 全部改進後 |
|---|---:|---:|
| 總時間 | 8.195 s | 2.631 s |
| 吞吐量 | 61,013 req/s | 190,077 req/s |

兩版都加上 directory listing 與 MIME，並關閉 kernel log。

## 編譯與執行

```bash
make
sudo insmod khttpd.ko port=8081 WWWROOT=/path/to/www
curl http://localhost:8081/
sudo rmmod khttpd
```

本專案為學習用途，請在測試環境執行。

## 未來改進

- **Event-driven：** 在 `data_ready` 有資料時才 `queue_work`，worker 不再被閒置的 keep-alive 連線佔住
- **Zero-copy：** 直接從 page cache 送出，避免多次記憶體複製

## License

以 MIT License 釋出，詳見 [LICENSE](LICENSE)。

- `http_parser.[ch]`：取自 [nodejs/http-parser](https://github.com/nodejs/http-parser)，Copyright Joyent, Inc. and other Node contributors，MIT License
- `htstress.c`：衍生自 [htstress](https://github.com/arut/htstress)，Copyright Roman Arutyunyan，2-clause BSD license

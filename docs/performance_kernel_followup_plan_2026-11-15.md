# 2026-11-15 晚間：核心負載、重複工作與資料升級續行

沿用 `performance-legacy-upgrade-20261114`。前輪結果位於
[整機效能與回收紀錄](performance_cleanup_results_2026-11-15.md)。本輪先固定現況、
測試因果，再修改真正消耗工作的責任入口；不加 CPU/RAM/I/O ceiling，不停用安全
防護或交易、取得工作來製造較低負載，也不擴張已暫停的遠端備份／獨立 recovery。

從必要工作量、每單位運算／搬運成本、相依關係、同步與外部等待拆開判斷。CPU
百分比不能回答所有問題：必須同時有完成時間、完整產物、writer／observer 成本。

1. Windows／WSL 同時固定區間採樣，PID/start 與 systemd invocation 相配，區分
   anonymous RAM、file cache、VRAM、磁碟容量與 I/O。Windows vmmem 與 guest 不相加。
2. 分析已取得的管理員 WPR：驗啟停 exit、事件遺失、實際時段，再解析 process、
   module 與 stack。名義 sleep 15 秒不當作整個 ETL 長度；start/stop rundown 與
   合併的 overhead 分開。trace 原件保留；工具匯出失敗不當成沒有負載。
3. 按當前熱點選共享實作；先建立能抓到錯誤的語義測試，凍結原版、候選與固定
   輸入，採 ABBA，記錄端到端 wall/CPU/I/O/RSS、完整值讀回及負向結果。獨立工作
   才並行；同一 mutable source／publication 的原子提交維持單一 owner。
4. 原生採用沿原服務／自然載入邊界，確認載入版本、當前 receipts 與公開讀回。
   不用 success exit 或 active 代替資料正確性，不把 component speedup 當整機 speedup。
5. 舊資料先讀既有最新清冊／隊列／pins，優先解除可證明的格式能力或封閉世代
   blocker，透過原 repack／retirement owner 推進。已授權刪除仍需 exact generation、
   原值保全、程序引用與既存適用 gates。unknown／old-only 先保留，不按名稱刪除。
6. 交付當前排行、具體修正、前後測速、採用成本、新舊／未知分母、實際新增退休
   名稱與物理回收。持續新增來源、外部來源缺件與未獲有效堆疊者不造全域 ETA。

原始收據：`artifacts/operations/performance_kernel_followup_20261115T0957/`。
Windows ETL 已完成於 `E:\StockAgentDiagnostics\CPU20261115T0947Retry1\cpu.etl`，
啟停均 0、administrator=true、1,814,036,480 bytes；xperf 回報實際 46.836 秒、lost
events/buffers 均 0。WPA 首次 profile 匯出失敗已保存，xperf 模組匯出成功；符號
歸因待續。這份追蹤沒有 DPC/ISR events，不能將沒有輸出解讀為 DPC/ISR 零成本。

# Pipelines + Channel Demo (超白話版本)

這個範例展示最常見的整合方式：

- **Pipelines**：負責「收 bytes / 拆 frame（黏包拆包）」
- **Channel**：負責「把已解析的 message 變成 async queue，交給多個 worker 處理（背壓、限流）」

## Frame 格式（length-prefix）
```
[4 bytes big-endian length][4 bytes messageId][UTF8 text bytes]
length = 4 + textBytesLength
```

## 執行
```bash
dotnet run --project PipelinesChannelDemo/PipelinesChannelDemo.csproj
```

## 你可以試試
- 把 Channel 容量 `capacity: 16` 改小，觀察 backpressure（Pipe 讀取迴圈會等待 `WriteAsync`）
- 把 workerCount 從 2 改成 1 或 4，看看吞吐差異
- 在 `HandleMessageAsync` 加重 DB/IO 延遲，看看系統如何「不阻塞 Pipe 拆包」

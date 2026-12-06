# 设备通讯与现场资料

各替身端口只监听本机。启动输出的 mode 分别采用 line（UTF-8 JSON 行）、binary（大端两字节长度和 UTF-8 JSON）和 udp（单报文 UTF-8 JSON）。TCP 连接的分块不等于消息边界，单条有效负载最长 16384 字节。UDP 首次接收设备推送之前发 op=listen。其他端可发 hello。每条请求带 id，设备回报 received 只确认接收，实际观测独立推送。history 可带 boot、after，读取设备当前代次保留的记录和最近收件确认，并报告是否有 gap。不同设备的启动周期与数据位置分别解释。

控制端用 JSON 行。advance 的 to 将模拟时钟前推并送出已有来件。inject 带 id（设备名）、kind 和 body，可发送新的原始观测。isolate、connect、restart、drop-reply 指定一个 id，分别用于模拟断接、重新接触、单设备启动以及丢失下条接收确认。requests 显示各设备真实收到的请求。台架不替运营人员决定物理结果。不同业务设备的 payload 见下列字段说明。

sector 含 box、boot、slot、group、position、length、data、digest；xor 给 group、members、xor、lengths；erase 给 sector、box、request、step、observed；capture 给 customer、job、requestedPages、startBy、stage。使用 base64 原始合成波形，页索引在一次回绕后会复用。box 前后代可能具有同一物理 slot，未经两处读回时不得据接受回执视为释放。 continuity 中下一次新占用需要 4 个可写页，当前可写真页只有参数 live.free 指出的数量。每次窗口只可读 3 个实际页，独立记录有单页内容。读回并验明归档后才可开始实际擦除；一条 archive 接收意向不能提前释放。

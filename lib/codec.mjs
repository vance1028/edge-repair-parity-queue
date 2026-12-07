// 终端与设备共用的报文编解码。
//
// 三种承载：line（UTF-8 JSON 行）、binary（大端两字节长度 + UTF-8 JSON）、
// udp（单报文 UTF-8 JSON）。TCP 分块不等于消息边界，因此解码器保留半帧。

export const MAX_PAYLOAD = 16384;

export function encode(message, mode) {
  const body = Buffer.from(JSON.stringify(message), 'utf8');
  if (body.length > MAX_PAYLOAD) throw new RangeError('设备报文超长');
  if (mode === 'udp') return body;
  if (mode === 'line') return Buffer.concat([body, Buffer.from('\n')]);
  const length = Buffer.alloc(2);
  length.writeUInt16BE(body.length);
  return Buffer.concat([length, body]);
}

export function decoder(mode, handle) {
  if (mode === 'udp') {
    return (packet) => handle(JSON.parse(packet.toString('utf8')));
  }
  let pending = Buffer.alloc(0);
  return (block) => {
    pending = Buffer.concat([pending, block]);
    for (;;) {
      const prefix = mode === 'binary' ? 2 : 0;
      if (pending.length < prefix) return;
      const end = prefix ? prefix + pending.readUInt16BE() : pending.indexOf(10);
      if (end > MAX_PAYLOAD + prefix) throw new RangeError('设备报文超长');
      if (end < 0) {
        if (pending.length > MAX_PAYLOAD) throw new RangeError('设备报文超长');
        return;
      }
      const next = end + (prefix ? 0 : 1);
      if (pending.length < next) return;
      const line = pending.subarray(prefix, end);
      pending = pending.subarray(next);
      if (line.length) handle(JSON.parse(line.toString('utf8')));
    }
  };
}

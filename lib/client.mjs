// 最小客户端：把 line/binary/udp 的差异收在一处。服务与测试都用它。
import { createConnection } from 'node:net';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import { encode, decoder } from './codec.mjs';

export async function open(port, mode, host = '127.0.0.1') {
  const udp = mode === 'udp';
  const socket = udp ? createSocket('udp4') : createConnection({ port, host });
  const queue = [];
  const waiters = [];
  socket.on(udp ? 'message' : 'data', decoder(mode, (message) => {
    const waiter = waiters.shift();
    if (waiter) waiter(message);
    else queue.push(message);
  }));
  socket.on('error', () => {});
  if (!udp) await once(socket, 'connect');

  const client = {
    socket,
    send(message) {
      const payload = encode(message, mode);
      if (udp) socket.send(payload, port, host);
      else socket.write(payload);
    },
    tryRead() {
      return queue.shift() ?? null;
    },
    async read(timeoutMs = 2000) {
      if (queue.length) return queue.shift();
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          const index = waiters.indexOf(waiter);
          if (index >= 0) waiters.splice(index, 1);
          reject(new Error('终端未返回数据'));
        }, timeoutMs);
        const waiter = (message) => { clearTimeout(timer); resolve(message); };
        waiters.push(waiter);
      });
    },
    // 读一条满足 predicate 的报文，期间把别的报文暂时留在队列里。
    async readMatching(predicate, timeoutMs = 2000) {
      const parked = [];
      const deadline = Date.now() + timeoutMs;
      try {
        while (Date.now() < deadline) {
          const message = await this.read(deadline - Date.now());
          if (predicate(message)) return message;
          parked.push(message);
        }
      } catch (error) {
        if (parked.length) throw error;
      } finally {
        queue.unshift(...parked);
      }
      throw new Error('未收到匹配的报文');
    },
    close() { if (udp) socket.close(); else socket.destroy(); },
  };
  return client;
}

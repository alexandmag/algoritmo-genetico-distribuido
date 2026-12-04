import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LamportClock } from '../src/lamport.js';

test('evento local e envio incrementam o relógio', () => {
  const clock = new LamportClock();
  assert.equal(clock.tick(), 1);
  assert.equal(clock.tick(), 2);
});

test('recebimento faz max(local, remoto) + 1', () => {
  const clock = new LamportClock();
  clock.tick();
  assert.equal(clock.receive(10), 11); // remoto adiantado: salta para frente
  assert.equal(clock.receive(3), 12); // remoto atrasado: só incrementa
});

test('envio -> recebimento respeita aconteceu-antes entre dois nós', () => {
  const a = new LamportClock();
  const b = new LamportClock();
  for (let i = 0; i < 5; i++) b.tick(); // b já teve eventos locais
  const sent = a.tick();
  const received = b.receive(sent);
  assert.ok(sent < received);
  const reply = b.tick();
  assert.ok(a.receive(reply) > reply);
});

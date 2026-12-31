/* eslint-env mocha */

const assert = require('assert')
const { Duplex } = require('stream')
const Client = require('../src/client')

function createSinkSocket () {
  return new Duplex({
    read () {},
    write (_chunk, _enc, cb) { cb() }
  })
}
const states = require('../src/states')
const { createSplitter } = require('../src/transforms/framing')
const { createDecompressor } = require('../src/transforms/compression')
const playPlugin = require('../src/client/play')
const [, writeVarInt, sizeOfVarInt] = require('protodef').types.varint

describe('forgemind-1.21.6 protocol fixes (P7, P14, P18)', () => {
  describe('P7: bundle_delimiter cap raised to 4096 and _hasBundlePacket never permanently flipped', () => {
    it('buffers up to 4096 packets in a bundle without flushing early', () => {
      const client = new Client(false, '1.21.6')
      client.state = states.PLAY
      assert.strictEqual(client._hasBundlePacket, true)

      const emitted = []
      client.on('packet', (data, meta) => {
        emitted.push(meta.name)
      })

      // Open bundle
      client.deserializer.emit('data', { data: { name: 'bundle_delimiter', params: {} }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      // Emit 100 packets (well above old 32 cap, within 4096 cap)
      for (let i = 0; i < 100; i++) {
        client.deserializer.emit('data', { data: { name: 'keep_alive', params: { keepAliveId: BigInt(i) } }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      }
      assert.strictEqual(emitted.length, 0, 'should buffer all 100 packets until closing delimiter')
      assert.strictEqual(client._hasBundlePacket, true)

      // Close bundle
      client.deserializer.emit('data', { data: { name: 'bundle_delimiter', params: {} }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      assert.strictEqual(emitted.length, 102, 'opening + 100 packets + closing delimiter emitted together')
      assert.strictEqual(emitted[0], 'bundle_delimiter')
      assert.strictEqual(emitted[101], 'bundle_delimiter')
      assert.strictEqual(client._hasBundlePacket, true)
    })

    it('flushes when exceeding 4096 packets without permanently disabling _hasBundlePacket', () => {
      const client = new Client(false, '1.21.6')
      client.state = states.PLAY

      const emitted = []
      client.on('packet', (data, meta) => {
        emitted.push(meta.name)
      })

      client.deserializer.emit('data', { data: { name: 'bundle_delimiter', params: {} }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      for (let i = 0; i < 4096; i++) {
        client.deserializer.emit('data', { data: { name: 'keep_alive', params: { keepAliveId: BigInt(i) } }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      }
      assert.strictEqual(emitted.length, 0, '4096 packets should still stay buffered')

      // 4097th packet exceeds cap -> flushes without disabling future bundles
      client.deserializer.emit('data', { data: { name: 'keep_alive', params: { keepAliveId: 4096n } }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      assert.strictEqual(emitted.length, 4098, 'opening delimiter + 4097 packets flushed')
      assert.strictEqual(client._hasBundlePacket, true, '_hasBundlePacket must remain true')

      // Subsequent bundle still works
      emitted.length = 0
      client.deserializer.emit('data', { data: { name: 'bundle_delimiter', params: {} }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      client.deserializer.emit('data', { data: { name: 'keep_alive', params: { keepAliveId: 1n } }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      assert.strictEqual(emitted.length, 0, 'next bundle should buffer again')
      client.deserializer.emit('data', { data: { name: 'bundle_delimiter', params: {} }, metadata: {}, buffer: Buffer.alloc(0), fullBuffer: Buffer.alloc(0) })
      assert.strictEqual(emitted.length, 3)
    })
  })

  describe('P14: safe client.write() guards and closeTimer unref/clear in end()', () => {
    it('does not write when socket is missing, destroyed, or not writable', () => {
      const client = new Client(false, '1.21.6')
      client.state = states.PLAY

      let serializerWrites = 0
      const origWrite = client.serializer.write.bind(client.serializer)
      client.serializer.write = (chunk) => {
        serializerWrites++
        return origWrite(chunk)
      }

      // No socket attached
      client.write('keep_alive', { keepAliveId: 1n })
      assert.strictEqual(serializerWrites, 0)

      // Destroyed socket
      const sock = createSinkSocket()
      client.setSocket(sock)
      sock.destroy()
      client.write('keep_alive', { keepAliveId: 2n })
      assert.strictEqual(serializerWrites, 0)
    })

    it('clears prior closeTimer and unrefs closeTimer on end()', () => {
      const client = new Client(false, '1.21.6')
      const sock = createSinkSocket()
      client.setSocket(sock)

      client.end('first')
      const firstTimer = client.closeTimer
      assert.ok(firstTimer)
      assert.strictEqual(firstTimer.hasRef(), false, 'closeTimer should be unrefed')

      client.end('second')
      const secondTimer = client.closeTimer
      assert.ok(secondTimer)
      assert.notStrictEqual(secondTimer, firstTimer)
      assert.strictEqual(secondTimer.hasRef(), false)

      clearTimeout(secondTimer)
      sock.destroy()
    })
  })

  describe('P18: framing negative length guard, decompressor error emit, play.js listener cleanup', () => {
    it('Splitter emits an error on negative VarInt packet length instead of looping', (done) => {
      const splitter = createSplitter()
      // -1 encoded as signed 32-bit VarInt is 5 bytes: ff ff ff ff 0f
      const negBuf = Buffer.from([0xff, 0xff, 0xff, 0xff, 0x0f, 0x00])
      splitter.once('error', (err) => {
        assert.ok(err instanceof Error)
        assert.match(err.message, /negative packet length/i)
        done()
      })
      splitter.write(negBuf)
    })

    it('Decompressor emits inflate errors when hideErrors is false', (done) => {
      const decompressor = createDecompressor(0, false)
      const header = Buffer.alloc(sizeOfVarInt(10))
      writeVarInt(10, header, 0)
      const corrupt = Buffer.concat([header, Buffer.from([0xde, 0xad, 0xbe, 0xef])])

      const origErr = console.error
      const origLog = console.log
      console.error = () => {}
      console.log = () => {}
      decompressor.once('error', (err) => {
        console.error = origErr
        console.log = origLog
        assert.ok(err instanceof Error)
        done()
      })
      decompressor.write(corrupt)
    })

    it('play.js cleans up code_of_conduct and config listeners across repeated server transfers', () => {
      const client = new Client(false, '1.21.6')
      const sock = createSinkSocket()
      client.setSocket(sock)
      client.state = states.LOGIN
      playPlugin(client, {})

      // Initial login enters configuration
      client.emit('success', { uuid: '00000000-0000-0000-0000-000000000001', username: 'Bot' })
      assert.strictEqual(client.state, states.CONFIGURATION)
      assert.strictEqual(client.listenerCount('code_of_conduct'), 1)

      // Finish configuration without server ever sending code_of_conduct
      client.emit('finish_configuration', {})
      assert.strictEqual(client.state, states.PLAY)
      assert.strictEqual(client.listenerCount('code_of_conduct'), 0)
      assert.strictEqual(client.listenerCount('select_known_packs'), 0)

      // Repeat 5 server transfers (start_configuration -> finish_configuration)
      for (let i = 0; i < 5; i++) {
        client.emit('start_configuration', {})
        assert.strictEqual(client.state, states.CONFIGURATION)
        assert.strictEqual(client.listenerCount('code_of_conduct'), 1)
        client.emit('finish_configuration', {})
        assert.strictEqual(client.state, states.PLAY)
        assert.strictEqual(client.listenerCount('code_of_conduct'), 0)
      }

      // Also verify cleanup on disconnect ('end') during configuration
      client.emit('start_configuration', {})
      assert.strictEqual(client.listenerCount('code_of_conduct'), 1)
      client.emit('end', 'disconnect')
      assert.strictEqual(client.listenerCount('code_of_conduct'), 0)

      sock.destroy()
    })
  })
})

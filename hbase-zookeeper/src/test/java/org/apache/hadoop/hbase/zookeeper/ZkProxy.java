/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.zookeeper;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * TCP forwarder between ZooKeeper clients and a ZooKeeper server, for tests. It parses the client
 * wire framing (4-byte length, then body; every frame after the ConnectRequest starts with a
 * RequestHeader of xid and type) so it can count requests by {@link OpCode}, delay them, and drop
 * the reply to an applied {@code multi}.
 */
public final class ZkProxy implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(ZkProxy.class);

  private static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;
  private static final int NO_XID = Integer.MIN_VALUE;

  private final String targetHost;
  private final int targetPort;
  private final ServerSocket listener;
  private final ExecutorService threads = Executors.newCachedThreadPool(
    new ThreadFactoryBuilder().setNameFormat("ZkProxy-%d").setDaemon(true).build());
  private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
  private final Map<Integer, AtomicLong> counts = new ConcurrentHashMap<>();
  private final Map<Integer, Runnable> beforeNext = new ConcurrentHashMap<>();
  private final AtomicBoolean dropNextMultiReply = new AtomicBoolean();
  private volatile long delayNanos;
  private volatile boolean closed;

  public ZkProxy(String targetHost, int targetPort) throws IOException {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    threads.execute(this::acceptLoop);
  }

  public int getPort() {
    return listener.getLocalPort();
  }

  /** Client requests of this {@link OpCode} seen since the last {@link #resetCounts()}. */
  public long getCount(int opCode) {
    AtomicLong c = counts.get(opCode);
    return c == null ? 0 : c.get();
  }

  /** All client requests except pings since the last {@link #resetCounts()}. */
  public long getTotalCount() {
    return counts.entrySet().stream().filter(e -> e.getKey() != OpCode.ping)
      .mapToLong(e -> e.getValue().get()).sum();
  }

  public void resetCounts() {
    counts.clear();
  }

  /** Clears counts, delay and any armed fault, so one test's leftovers can't fire in the next. */
  public void reset() {
    resetCounts();
    delayNanos = 0;
    beforeNext.clear();
    dropNextMultiReply.set(false);
  }

  /** Adds this latency to every client request. Requests stay pipelined and in order. */
  public void setDelay(long delay, TimeUnit unit) {
    delayNanos = unit.toNanos(delay);
  }

  /**
   * Forwards the next {@code multi}, waits for the server's reply, discards it and closes that
   * connection. The client sees ConnectionLoss although the server applied the write.
   */
  public void dropNextMultiReply() {
    dropNextMultiReply.set(true);
  }

  /**
   * Runs {@code action} once, on the proxy thread, just before the next request of this
   * {@link OpCode} is forwarded. Lets a test change server state between a client's reads and its
   * write. The action must not send requests through this proxy.
   */
  public void runBeforeNext(int opCode, Runnable action) {
    beforeNext.put(opCode, action);
  }

  /** Closes every proxied connection. Sessions survive; clients reconnect through the proxy. */
  public void resetConnections() {
    for (Connection c : connections) {
      c.close();
    }
  }

  @Override
  public void close() throws IOException {
    closed = true;
    listener.close();
    resetConnections();
    threads.shutdownNow();
  }

  private void acceptLoop() {
    while (!closed) {
      try {
        Socket client = listener.accept();
        try {
          connect(client);
        } catch (IOException e) {
          client.close();
          throw e;
        }
      } catch (IOException e) {
        if (!closed) {
          LOG.warn("accept failed", e);
        }
      }
    }
  }

  private void connect(Socket client) throws IOException {
    Socket server = new Socket(targetHost, targetPort);
    try {
      Connection c = new Connection(client, server);
      connections.add(c);
      c.start();
    } catch (IOException e) {
      server.close();
      throw e;
    }
  }

  private static byte[] readFrame(DataInputStream in) throws IOException {
    int len = in.readInt();
    if (len < 0 || len > MAX_FRAME_BYTES) {
      throw new IOException("Bad ZooKeeper frame length " + len);
    }
    byte[] body = new byte[len];
    in.readFully(body);
    return body;
  }

  private static void writeFrame(DataOutputStream out, byte[] body) throws IOException {
    out.writeInt(body.length);
    out.write(body);
    out.flush();
  }

  private static final class Pending {
    final byte[] frame;
    final long dueNanos;

    Pending(byte[] frame, long dueNanos) {
      this.frame = frame;
      this.dueNanos = dueNanos;
    }
  }

  private static final Pending CLOSED = new Pending(new byte[0], 0);

  private final class Connection {
    private final Socket client;
    private final Socket server;
    private final BlockingQueue<Pending> toServer = new LinkedBlockingQueue<>();
    private volatile int xidToDrop = NO_XID;

    Connection(Socket client, Socket server) throws IOException {
      this.client = client;
      this.server = server;
      client.setTcpNoDelay(true);
      server.setTcpNoDelay(true);
    }

    void start() {
      threads.execute(() -> run(this::readClient));
      threads.execute(() -> run(this::writeServer));
      threads.execute(() -> run(this::readServer));
    }

    private void readClient() throws IOException {
      DataInputStream in = new DataInputStream(client.getInputStream());
      toServer.add(new Pending(readFrame(in), System.nanoTime()));
      for (;;) {
        byte[] frame = readFrame(in);
        ByteBuffer header = ByteBuffer.wrap(frame);
        int xid = header.getInt();
        int type = header.getInt();
        counts.computeIfAbsent(type, k -> new AtomicLong()).incrementAndGet();
        Runnable action = beforeNext.remove(type);
        if (action != null) {
          action.run();
        }
        if (type == OpCode.multi && dropNextMultiReply.compareAndSet(true, false)) {
          xidToDrop = xid;
        }
        toServer.add(new Pending(frame, System.nanoTime() + delayNanos));
      }
    }

    private void writeServer() throws IOException, InterruptedException {
      DataOutputStream out = new DataOutputStream(server.getOutputStream());
      for (;;) {
        Pending p = toServer.take();
        if (p == CLOSED) {
          return;
        }
        long wait = p.dueNanos - System.nanoTime();
        if (wait > 0) {
          TimeUnit.NANOSECONDS.sleep(wait);
        }
        writeFrame(out, p.frame);
      }
    }

    private void readServer() throws IOException {
      DataInputStream in = new DataInputStream(server.getInputStream());
      DataOutputStream out = new DataOutputStream(client.getOutputStream());
      writeFrame(out, readFrame(in));
      for (;;) {
        byte[] frame = readFrame(in);
        if (xidToDrop != NO_XID && ByteBuffer.wrap(frame).getInt() == xidToDrop) {
          LOG.info("Dropped reply to multi xid={} and closing the connection", xidToDrop);
          close();
          return;
        }
        writeFrame(out, frame);
      }
    }

    private void run(IoTask task) {
      try {
        task.run();
      } catch (IOException | InterruptedException e) {
        LOG.debug("Proxied connection ended", e);
      } finally {
        close();
      }
    }

    void close() {
      connections.remove(this);
      closeQuietly(client);
      closeQuietly(server);
      toServer.add(CLOSED);
    }
  }

  private static void closeQuietly(Closeable c) {
    try {
      c.close();
    } catch (IOException e) {
      LOG.debug("close failed", e);
    }
  }

  @FunctionalInterface
  private interface IoTask {
    void run() throws IOException, InterruptedException;
  }
}

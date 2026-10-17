/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.client.rpc;

import static org.apache.hadoop.hdds.client.ECReplicationConfig.EcCodec.RS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneDataStreamOutput;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.protocolPB.Hadoop3OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OmTransport;
import org.apache.hadoop.ozone.om.protocolPB.OmTransportFactory;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Baseline benchmark for writing EC keys, with RATIS/THREE keys written through the regular and the streaming
 * (DataStream) path as a reference.
 *
 * <p>The EC client writes each stripe to all d+p datanodes and waits for every WriteChunk and then every PutBlock
 * to complete before it starts the next stripe. This benchmark does not change the client, so it cannot measure
 * that wait directly. It compares arms that change how often the client waits instead:
 * <ul>
 *   <li>1MB and 4MB cells of the same policy: a 4MB cell writes the same bytes in 4 times fewer stripes;</li>
 *   <li>{@code ozone.client.ec.stripe.queue.size} 2 (default) and 8: more encoded stripes may be queued before
 *   the client blocks, but still only one stripe is written at a time;</li>
 *   <li>RATIS/THREE through {@code createKey} and through {@code createStreamKey}, which write the same bytes
 *   without a per-stripe wait.</li>
 * </ul>
 * Every arm has its own clients, so arms do not share datanode connections. In each round every arm writes new keys
 * from the same data, with 1 and with {@link #WRITERS} writers starting together; the arm order rotates every round
 * and the warm-up rounds are not measured. Keys are not deleted until the cluster shuts down, so block deletion does
 * not run during the measured writes. The written data is read back and checked after the first warm-up round and
 * after the last round.
 *
 * <p>The clients send their OM requests through {@link TimedOmTransportFactory}, which times every OM call made by
 * the writer thread. A key's data time is its write time without those OM calls (open, allocate block, commit), so
 * it covers what the EC client does with the datanodes. The OM commits each request to its Raft log, and on macOS
 * that fsync is a full device flush that can take over 100ms, so the OM time is reported apart from the data time.
 *
 * <p>All datanodes run in this JVM, share one disk and are reached over loopback, so a round trip to a datanode
 * costs far less than on a real network and the per-stripe wait weighs less here than it would in a cluster.
 * With several writers, the writers and all the datanodes share the CPUs of one machine.
 *
 * <p>Run with:
 * <pre>
 *   mvn -pl :ozone-integration-test test -Dtest=TestEcWriteBenchmark \
 *     -Dexcluded-test-groups= -DskipShade -DskipRecon
 * </pre>
 * For profiling, {@code -DecWriteBench.arm=<part of an arm name>} measures only the matching arms,
 * {@code -DecWriteBench.writers=1} only that writer count and {@code -DecWriteBench.rounds=<n>} sets the number of
 * measured rounds. The writer threads are named {@code ec-bench-writer-<n>}.
 */
@Tag("benchmark")
public class TestEcWriteBenchmark {

  private static final Logger LOG = LoggerFactory.getLogger(TestEcWriteBenchmark.class);

  private static final String EC_STRIPE_QUEUE_SIZE_KEY = "ozone.client.ec.stripe.queue.size";
  private static final int MB = 1024 * 1024;
  /** Size of each key: whole stripes of every policy (3MB, 12MB and 6MB stripes). */
  private static final int KEY_SIZE = 96 * MB;
  /** Bytes passed to each write() call. */
  private static final int WRITE_SIZE = 4 * MB;
  private static final int WARMUP_ROUNDS = 2;
  private static final int ROUNDS = Integer.getInteger("ecWriteBench.rounds", 5);
  /** Only the arms whose name contains this, if set. */
  private static final String ARM_FILTER = System.getProperty("ecWriteBench.arm");
  /** Writer counts to measure, e.g. {@code -DecWriteBench.writers=1,4,16}. */
  private static final int[] WRITER_COUNTS = Arrays.stream(System.getProperty("ecWriteBench.writers", "1,4")
      .split(",")).mapToInt(w -> Integer.parseInt(w.trim())).toArray();
  /** Concurrent writers, and the number of clients per arm. */
  private static final int WRITERS = Arrays.stream(WRITER_COUNTS).max().getAsInt();
  /** All writers of an arm share one client, as freon threads and the S3 Gateway do. */
  private static final boolean SHARED_CLIENT = Boolean.getBoolean("ecWriteBench.sharedClient");
  /** Only the cluster with this many datanodes, if set. */
  private static final Integer DATANODES_FILTER = Integer.getInteger("ecWriteBench.datanodes");
  private static final int[] STRIPE_QUEUE_SIZES = {2, 8};
  private static final ECReplicationConfig RS_3_2_1M = new ECReplicationConfig(3, 2, RS, MB);
  private static final ECReplicationConfig RS_3_2_4M = new ECReplicationConfig(3, 2, RS, 4 * MB);
  private static final ECReplicationConfig RS_6_3_1M = new ECReplicationConfig(6, 3, RS, MB);
  private static final ReplicationConfig RATIS_THREE = RatisReplicationConfig.getInstance(ReplicationFactor.THREE);
  /** Nanoseconds the current thread spent in OM calls since the last reset: all calls, and CommitKey. */
  private static final ThreadLocal<long[]> OM_NANOS = ThreadLocal.withInitial(() -> new long[2]);

  @Nested
  class FiveDatanodes extends ClusterBenchmark {
    FiveDatanodes() {
      super(5, Arrays.asList(RS_3_2_1M, RS_3_2_4M));
    }
  }

  @Nested
  class NineDatanodes extends ClusterBenchmark {
    NineDatanodes() {
      super(9, Arrays.asList(RS_3_2_1M, RS_3_2_4M, RS_6_3_1M));
    }
  }

  /**
   * The benchmark on one cluster.
   */
  @TestInstance(TestInstance.Lifecycle.PER_CLASS)
  abstract class ClusterBenchmark {

    private final int datanodes;
    private final List<ECReplicationConfig> policies;
    private final String volumeName = "benchvol";
    private final String bucketName = "benchbucket";
    private final List<Arm> arms = new ArrayList<>();
    private MiniOzoneCluster cluster;
    private byte[] data;
    private long dataCrc;

    ClusterBenchmark(int datanodes, List<ECReplicationConfig> policies) {
      this.datanodes = datanodes;
      this.policies = policies;
    }

    @BeforeAll
    void init() throws Exception {
      assumeTrue(DATANODES_FILTER == null || DATANODES_FILTER == datanodes, "ecWriteBench.datanodes");
      cluster = MiniOzoneCluster.newBuilder(new OzoneConfiguration())
          .setNumDatanodes(datanodes)
          .build();
      cluster.waitForClusterToBeReady();
      cluster.waitForPipelineTobeReady(ReplicationFactor.THREE, 180000);

      for (ECReplicationConfig policy : policies) {
        for (int queueSize : STRIPE_QUEUE_SIZES) {
          addArm("EC " + policy.getReplication() + " q=" + queueSize, policy, false, queueSize);
        }
      }
      addArm("RATIS/THREE", RATIS_THREE, false, STRIPE_QUEUE_SIZES[0]);
      addArm("RATIS/THREE stream", RATIS_THREE, true, STRIPE_QUEUE_SIZES[0]);
      assertFalse(arms.isEmpty(), "no arm matches ecWriteBench.arm=" + ARM_FILTER);

      ObjectStore objectStore = arms.get(0).clients.get(0).getObjectStore();
      objectStore.createVolume(volumeName);
      objectStore.getVolume(volumeName).createBucket(bucketName);

      data = new byte[KEY_SIZE];
      new Random(20261013L).nextBytes(data);
      CRC32 crc = new CRC32();
      crc.update(data, 0, KEY_SIZE);
      dataCrc = crc.getValue();
    }

    private void addArm(String name, ReplicationConfig replication, boolean stream, int stripeQueueSize)
        throws IOException {
      if (ARM_FILTER == null || name.contains(ARM_FILTER)) {
        arms.add(new Arm(name, replication, stream, stripeQueueSize));
      }
    }

    @AfterAll
    void shutdown() {
      for (Arm arm : arms) {
        IOUtils.closeQuietly(arm.clients);
      }
      if (cluster != null) {
        cluster.shutdown();
      }
    }

    @Test
    void benchmarkWrites() throws Exception {
      StringBuilder report = new StringBuilder();
      for (int writers : WRITER_COUNTS) {
        report.append(String.format("%n"
            + "BENCHRESULT EC write baseline - %d datanodes, %d writer(s), %s%n"
            + "  key size=%d MB, write() size=%d MB, rounds=%d (after %d warm-up)%n"
            + "  MB/s = median aggregate throughput; data MB/s = the same without OM calls (writers x key size /"
            + " slowest writer's data time)%n"
            + "  p50 ms: key = createKey to end of close(); data = key without OM calls; commit = OM CommitKey;"
            + " other OM = open + allocate;%n"
            + "  final = close() without CommitKey (last stripe, final PutBlock)%n"
            + "  %-26s %8s %9s | %8s %8s %8s %8s %8s | %8s%n",
            datanodes, writers, SHARED_CLIENT ? "1 shared client" : "1 client per writer",
            KEY_SIZE / MB, WRITE_SIZE / MB, ROUNDS, WARMUP_ROUNDS,
            "arm", "MB/s", "data MB/s", "key", "data", "commit", "other OM", "final", "data max"));
        for (Arm arm : arms) {
          arm.reset();
        }
        for (int round = -WARMUP_ROUNDS; round < ROUNDS; round++) {
          for (int a = 0; a < arms.size(); a++) {
            int armIndex = Math.floorMod(a + round, arms.size());
            Run run = writeConcurrently(arms.get(armIndex), writers, keyPrefix(writers, round, armIndex));
            if (round >= 0) {
              arms.get(armIndex).add(run);
            }
          }
          if (round == -WARMUP_ROUNDS || round == ROUNDS - 1) {
            for (int a = 0; a < arms.size(); a++) {
              verifyKey(arms.get(a), keyPrefix(writers, round, a) + 0);
            }
          }
        }
        for (Arm arm : arms) {
          report.append(String.format("  %-26s %8.1f %9.1f | %8.1f %8.1f %8.1f %8.1f %8.1f | %8.1f%n",
              arm.name, median(arm.throughputs), median(arm.dataThroughputs),
              millis(arm.keys.percentile(0.50)), millis(arm.datas.percentile(0.50)),
              millis(arm.commits.percentile(0.50)), millis(arm.otherOms.percentile(0.50)),
              millis(arm.finals.percentile(0.50)), millis(arm.datas.max())));
        }
      }
      if (!policies.contains(RS_6_3_1M)) {
        report.append(String.format("  %s needs 9 datanodes, not measured on %d%n",
            RS_6_3_1M.getReplication(), datanodes));
      }
      LOG.info(report.toString());
    }

    /**
     * Writes one key per writer, each through its own client of the arm, all writers starting together, and
     * returns the aggregate throughput with the per-key latencies.
     */
    private Run writeConcurrently(Arm arm, int writers, String keyPrefix) throws Exception {
      ExecutorService pool = Executors.newFixedThreadPool(writers,
          new ThreadFactoryBuilder().setNameFormat("ec-bench-writer-%d").build());
      try {
        CountDownLatch ready = new CountDownLatch(writers);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<long[]>> writes = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
          OzoneClient client = arm.clients.get(SHARED_CLIENT ? 0 : i);
          String key = keyPrefix + i;
          writes.add(() -> {
            ready.countDown();
            start.await();
            return writeKey(client, arm, key);
          });
        }
        List<Future<long[]>> futures = new ArrayList<>();
        for (Callable<long[]> write : writes) {
          futures.add(pool.submit(write));
        }
        ready.await();
        long startNanos = System.nanoTime();
        start.countDown();
        Run run = new Run();
        long slowestData = 0;
        for (Future<long[]> f : futures) {
          long[] latencies = f.get();
          long dataNanos = latencies[0] - latencies[2];
          run.keys.add(latencies[0]);
          run.datas.add(dataNanos);
          run.commits.add(latencies[3]);
          run.otherOms.add(latencies[2] - latencies[3]);
          run.finals.add(latencies[1] - latencies[3]);
          slowestData = Math.max(slowestData, dataNanos);
        }
        long elapsed = System.nanoTime() - startNanos;
        run.throughput = mbPerSecond(writers, elapsed);
        run.dataThroughput = mbPerSecond(writers, slowestData);
        return run;
      } finally {
        pool.shutdownNow();
      }
    }

    /**
     * Writes the data as one key and returns the nanoseconds of the whole write, of close(), of all OM calls and of
     * the CommitKey call.
     */
    private long[] writeKey(OzoneClient client, Arm arm, String key) throws IOException {
      OzoneBucket bucket = bucket(client);
      long[] om = OM_NANOS.get();
      om[0] = 0;
      om[1] = 0;
      long keyStart = System.nanoTime();
      long closeStart;
      if (arm.stream) {
        ByteBuffer buffer = ByteBuffer.wrap(data).asReadOnlyBuffer();
        try (OzoneDataStreamOutput out = bucket.createStreamKey(key, KEY_SIZE, arm.replication,
            Collections.emptyMap())) {
          for (int off = 0; off < KEY_SIZE; off += WRITE_SIZE) {
            out.write(buffer, off, WRITE_SIZE);
          }
          closeStart = System.nanoTime();
        }
      } else {
        try (OzoneOutputStream out = bucket.createKey(key, KEY_SIZE, arm.replication, Collections.emptyMap())) {
          for (int off = 0; off < KEY_SIZE; off += WRITE_SIZE) {
            out.write(data, off, WRITE_SIZE);
          }
          closeStart = System.nanoTime();
        }
      }
      long end = System.nanoTime();
      return new long[] {end - keyStart, end - closeStart, om[0], om[1]};
    }

    /** The key has the arm's replication and returns the written data. */
    private void verifyKey(Arm arm, String key) throws IOException {
      OzoneBucket bucket = bucket(arm.clients.get(0));
      assertEquals(arm.replication, bucket.getKey(key).getReplicationConfig(), key);
      byte[] buf = new byte[WRITE_SIZE];
      CRC32 crc = new CRC32();
      long total = 0;
      try (InputStream in = bucket.readKey(key)) {
        int n;
        while ((n = in.read(buf)) > 0) {
          crc.update(buf, 0, n);
          total += n;
        }
      }
      assertEquals(KEY_SIZE, total, key);
      assertEquals(dataCrc, crc.getValue(), key);
    }

    private OzoneBucket bucket(OzoneClient client) throws IOException {
      return client.getObjectStore().getVolume(volumeName).getBucket(bucketName);
    }

    /** One way of writing keys, with {@link #WRITERS} clients and the measured rounds of the current writer count. */
    private final class Arm {
      private final String name;
      private final ReplicationConfig replication;
      private final boolean stream;
      private final List<OzoneClient> clients = new ArrayList<>();
      private final List<Double> throughputs = new ArrayList<>();
      private final List<Double> dataThroughputs = new ArrayList<>();
      private final Samples keys = new Samples();
      private final Samples datas = new Samples();
      private final Samples commits = new Samples();
      private final Samples otherOms = new Samples();
      private final Samples finals = new Samples();

      Arm(String name, ReplicationConfig replication, boolean stream, int stripeQueueSize) throws IOException {
        this.name = name;
        this.replication = replication;
        this.stream = stream;
        OzoneConfiguration clientConf = new OzoneConfiguration(cluster.getConf());
        clientConf.setInt(EC_STRIPE_QUEUE_SIZE_KEY, stripeQueueSize);
        clientConf.set(OMConfigKeys.OZONE_OM_TRANSPORT_CLASS, TimedOmTransportFactory.class.getName());
        for (int i = 0; i < (SHARED_CLIENT ? 1 : WRITERS); i++) {
          clients.add(OzoneClientFactory.getRpcClient(clientConf));
        }
      }

      void add(Run run) {
        throughputs.add(run.throughput);
        dataThroughputs.add(run.dataThroughput);
        keys.values.addAll(run.keys);
        datas.values.addAll(run.datas);
        commits.values.addAll(run.commits);
        otherOms.values.addAll(run.otherOms);
        finals.values.addAll(run.finals);
      }

      void reset() {
        throughputs.clear();
        dataThroughputs.clear();
        for (Samples samples : Arrays.asList(keys, datas, commits, otherOms, finals)) {
          samples.values.clear();
        }
      }
    }
  }

  private static String keyPrefix(int writers, int round, int armIndex) {
    return "w" + writers + "-r" + round + "-a" + armIndex + "-";
  }

  private static double mbPerSecond(int writers, long nanos) {
    return (double) writers * KEY_SIZE / MB / (nanos / (double) TimeUnit.SECONDS.toNanos(1));
  }

  private static double millis(double nanos) {
    return nanos / TimeUnit.MILLISECONDS.toNanos(1);
  }

  private static double median(List<Double> values) {
    List<Double> sorted = new ArrayList<>(values);
    Collections.sort(sorted);
    return sorted.get(sorted.size() / 2);
  }

  /** One measured run of one arm. */
  private static final class Run {
    private double throughput;
    private double dataThroughput;
    private final List<Long> keys = new ArrayList<>();
    private final List<Long> datas = new ArrayList<>();
    private final List<Long> commits = new ArrayList<>();
    private final List<Long> otherOms = new ArrayList<>();
    private final List<Long> finals = new ArrayList<>();
  }

  /**
   * The default OM transport, timing every call made by the calling thread into {@link #OM_NANOS}.
   * Selected through {@code ozone.om.transport.class}, so it needs a public no-argument constructor.
   */
  public static class TimedOmTransportFactory implements OmTransportFactory {
    @Override
    public OmTransport createOmTransport(ConfigurationSource conf, UserGroupInformation ugi, String omServiceId)
        throws IOException {
      return new TimedOmTransport(new Hadoop3OmTransport(conf, ugi, omServiceId));
    }
  }

  private static final class TimedOmTransport implements OmTransport {
    private final OmTransport delegate;

    TimedOmTransport(OmTransport delegate) {
      this.delegate = delegate;
    }

    @Override
    public OMResponse submitRequest(OMRequest payload) throws IOException {
      long start = System.nanoTime();
      try {
        return delegate.submitRequest(payload);
      } finally {
        long elapsed = System.nanoTime() - start;
        long[] om = OM_NANOS.get();
        om[0] += elapsed;
        if (payload.getCmdType() == Type.CommitKey) {
          om[1] += elapsed;
        }
      }
    }

    @Override
    public Text getDelegationTokenService() {
      return delegate.getDelegationTokenService();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }

  /** Nanosecond samples with a percentile. */
  private static final class Samples {
    private final List<Long> values = new ArrayList<>();

    double percentile(double p) {
      List<Long> sorted = new ArrayList<>(values);
      Collections.sort(sorted);
      int index = (int) Math.ceil(p * sorted.size()) - 1;
      return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }

    double max() {
      return Collections.max(values);
    }
  }
}

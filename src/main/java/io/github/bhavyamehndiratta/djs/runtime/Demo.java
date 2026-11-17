package io.github.bhavyamehndiratta.djs.runtime;

import io.github.bhavyamehndiratta.djs.net.NodeId;
import io.github.bhavyamehndiratta.djs.scheduler.EffectStore;
import io.github.bhavyamehndiratta.djs.scheduler.Handler;
import io.github.bhavyamehndiratta.djs.scheduler.JobSpec;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/** A short live demo: 3 nodes and 2 workers, kill the leader, keep scheduling. Usage: bin/djs demo */
public final class Demo {

    private static final String HOST = "127.0.0.1";
    private static final long TICK_MS = 20;
    private static final long LEASE_TICKS = 30;
    private static final String RED = "\033[1;31m";
    private static final String GREEN = "\033[1;32m";
    private static final String RESET = "\033[0m";
    /** Held so the log level below is not garbage collected. Only gRPC library INFO logging is silenced. */
    private static final Logger GRPC_LOGS = Logger.getLogger("io.grpc");

    private Demo() {
    }

    private static void say(String s) {
        System.out.println(s);
        System.out.flush();
    }

    private static void pause(long ms) throws InterruptedException {
        Thread.sleep(ms);
    }

    static final class DemoHandler implements Handler {
        private final EffectStore world = new EffectStore();
        final Set<String> executed = ConcurrentHashMap.newKeySet();

        @Override
        public int durationTicks(String args) {
            return 1;
        }

        @Override
        public Result run(String runId, long token, String args, EffectStore ignored) {
            EffectStore.Result r;
            synchronized (world) {
                r = world.apply(runId, token);
            }
            if (r == EffectStore.Result.APPLIED) {
                executed.add(args);
                say("  effect applied once: " + args + " (fencing token " + token + ")");
            }
            return r == EffectStore.Result.STALE ? Result.STALE : Result.SUCCESS;
        }

        int duplicates() {
            synchronized (world) {
                return world.duplicateEffects().size();
            }
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static NodeId awaitLeader(Map<NodeId, SchedulerServer> servers, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (Map.Entry<NodeId, SchedulerServer> e : new ArrayList<>(servers.entrySet())) {
                if (e.getValue().isLeader()) {
                    return e.getKey();
                }
            }
            Thread.sleep(5);
        }
        throw new IllegalStateException("no leader within " + timeoutMs + " ms");
    }

    private static boolean submitAndWait(RemoteClient client, DemoHandler h, String jobId) throws InterruptedException {
        JobSpec spec = JobSpec.once("demo", jobId, System.currentTimeMillis(), 5);
        var r = client.submit(jobId, spec, jobId);
        say("  " + jobId + ": " + String.valueOf(r.status()).toLowerCase());
        long deadline = System.currentTimeMillis() + 20_000;
        while (!h.executed.contains(jobId) && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        return h.executed.contains(jobId);
    }

    public static void main(String[] args) throws Exception {
        GRPC_LOGS.setLevel(Level.SEVERE);
        Path dir = Files.createTempDirectory("djs-demo");
        Map<NodeId, String> spec = new TreeMap<>();
        Map<NodeId, SchedulerServer> servers = new TreeMap<>();
        List<WorkerProcess> workers = new ArrayList<>();
        DemoHandler handler = new DemoHandler();
        RemoteClient client = null;
        try {
            say("Starting 3 nodes and 2 workers (real gRPC on localhost, Raft log on disk)");
            say("Cluster: 3 nodes, one leader accepts and assigns jobs, two followers replicate its log");
            for (int i = 1; i <= 3; i++) {
                spec.put(new NodeId("n" + i), HOST + ":" + freePort());
            }
            for (NodeId id : spec.keySet()) {
                servers.put(id, new SchedulerServer(id, spec, dir.resolve(id.value()), HOST, TICK_MS, LEASE_TICKS));
            }
            for (int i = 1; i <= 2; i++) {
                workers.add(new WorkerProcess(new NodeId("w" + i), spec, HOST, 0, TICK_MS, new EffectStore(),
                        Map.of("demo", handler)));
            }
            client = new RemoteClient(spec, HOST, TICK_MS, 30_000);
            NodeId leader = awaitLeader(servers, 20_000);
            pause(1000);
            say("Leader elected: " + leader.value());
            pause(1200);

            say("Step 1: submit job-1");
            boolean first = submitAndWait(client, handler, "job-1");
            say(first ? "  job-1 finished" : "  job-1 did NOT finish");
            pause(1500);

            say(RED + "Step 2: crash the leader node " + leader.value() + " (simulated server failure)" + RESET);
            long t0 = System.nanoTime();
            servers.remove(leader).close();
            NodeId next = awaitLeader(servers, 30_000);
            say(GREEN + "  " + next.value() + " took over as leader after " + (System.nanoTime() - t0) / 1_000_000 + " ms" + RESET);
            pause(1500);

            say("Step 3: submit job-2 to the surviving nodes");
            boolean second = submitAndWait(client, handler, "job-2");
            say(second ? "  job-2 finished" : "  job-2 did NOT finish");
            pause(300);

            boolean ok = handler.executed.size() == 2 && handler.duplicates() == 0;
            say((ok ? GREEN : RED) + "RESULT: " + handler.executed.size() + " of 2 jobs executed, "
                    + handler.duplicates() + " duplicate effects" + RESET);
        } finally {
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException e) {
                    // best effort
                }
            }
            for (WorkerProcess w : workers) {
                w.close();
            }
            for (SchedulerServer s : servers.values()) {
                s.close();
            }
            try (Stream<Path> walk = Files.walk(dir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            } catch (IOException e) {
                // temp dir
            }
        }
        System.exit(0);
    }
}

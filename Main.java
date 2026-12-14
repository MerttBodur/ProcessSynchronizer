import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class Main {
    public static void main(String[] args) {
        Configuration configuration;
        try {
            configuration = new Configuration(args);
        } catch (IllegalArgumentException invalid) {
            System.err.println(invalid.getMessage());
            System.err.println("Usage: java Main P C K J productionDelayMs printingDelayMs");
            System.exit(2);
            return;
        }

        try {
            run(configuration);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            System.err.println("Simulation aborted after an interruption or worker failure.");
            System.exit(1);
        } catch (IllegalStateException failure) {
            System.err.println("Simulation failed: " + failure.getMessage());
            System.exit(1);
        }
    }

    private static void run(Configuration configuration) throws InterruptedException {
        BoundedPrintQueue queue = new BoundedPrintQueue(configuration.capacity);
        List<Thread> clients = new ArrayList<>();
        List<Thread> printers = new ArrayList<>();
        List<Printer> printerTasks = new ArrayList<>();
        Thread driver = Thread.currentThread();
        Thread.UncaughtExceptionHandler onWorkerFailure = (worker, failure) -> {
            driver.interrupt();
            System.err.println(worker.getName() + " failed: " + failure);
        };

        for (int index = 0; index < configuration.printers; index++) {
            Printer printer = new Printer(queue, configuration.printingDelayMillis);
            printerTasks.add(printer);
            printers.add(workerThread(printer, "printer-" + (index + 1), onWorkerFailure));
        }
        for (int index = 0; index < configuration.clients; index++) {
            int clientId = index + 1;
            Client client = new Client(queue, clientId, configuration.jobsPerClient,
                    configuration.productionDelayMillis);
            clients.add(workerThread(client, "client-" + clientId, onWorkerFailure));
        }

        List<Thread> workers = new ArrayList<>(printers);
        workers.addAll(clients);
        boolean workersFinished = false;
        try {
            for (Thread worker : workers) {
                worker.start();
            }
            joinAll(clients);
            for (int index = 0; index < configuration.printers; index++) {
                queue.put(PrintJob.stop());
            }
            joinAll(printers);

            // A join may return immediately if its worker has already terminated.
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            workersFinished = true;
        } finally {
            if (!workersFinished) {
                cancelAndJoin(workers);
            }
        }

        verifyResults(configuration, queue.snapshot(), printerTasks);
    }

    private static void verifyResults(Configuration configuration, BoundedPrintQueue.Audit audit,
            List<Printer> printerTasks) {
        if (audit.finalSize != 0 || audit.peakSize > configuration.capacity) {
            throw new IllegalStateException("Queue capacity or final size check failed");
        }
        // The removal history must contain the same job instances in insertion order.
        if (!audit.insertions.equals(audit.removals)) {
            throw new IllegalStateException("Insertion and removal histories differ");
        }

        long expected = (long) configuration.clients * configuration.jobsPerClient;
        Set<String> expectedIds = new HashSet<>();
        for (int client = 0; client < configuration.clients; client++) {
            for (int job = 0; job < configuration.jobsPerClient; job++) {
                expectedIds.add(PrintJob.ordinary(client + 1, job + 1).getId());
            }
        }
        if (expectedIds.size() != expected) {
            throw new IllegalStateException("Expected job IDs are not unique");
        }

        Set<String> pendingInsertions = new HashSet<>(expectedIds);
        int stops = 0;
        for (PrintJob job : audit.insertions) {
            if (job.isStop()) {
                stops++;
            } else {
                if (stops > 0) {
                    throw new IllegalStateException("Ordinary job inserted after a stop job: " + job.getId());
                }
                if (!pendingInsertions.remove(job.getId())) {
                    throw new IllegalStateException("Duplicate or unexpected insertion: " + job.getId());
                }
            }
        }
        if (stops != configuration.printers) {
            throw new IllegalStateException("Expected " + configuration.printers + " stop jobs, got " + stops);
        }
        if (!pendingInsertions.isEmpty()) {
            throw new IllegalStateException("Missing insertions: " + pendingInsertions.size());
        }

        List<Printer.Completion> completions = new ArrayList<>();
        for (Printer printer : printerTasks) {
            for (Printer.Completion completion : printer.completions()) {
                if (!expectedIds.remove(completion.jobId)) {
                    throw new IllegalStateException("Duplicate or unexpected completion: " + completion.jobId);
                }
                completions.add(completion);
            }
        }
        if (!expectedIds.isEmpty()) {
            throw new IllegalStateException("Missing completions: " + expectedIds.size());
        }

        System.out.printf("Verified %d ordinary jobs. Inserted=%d, removed=%d, completed=%d.%n",
                expected, audit.insertions.size() - stops, audit.removals.size() - stops, completions.size());
        System.out.printf("FIFO verified. Peak queue size=%d/%d, final=%d, stops=%d, parallel printing=%s.%n",
                audit.peakSize, configuration.capacity, audit.finalSize, stops, hasOverlappingPrints(completions));
    }

    private static boolean hasOverlappingPrints(List<Printer.Completion> completions) {
        if (completions.size() < 2) {
            return false;
        }

        long reference = completions.get(0).startedAtNanos;
        completions.sort(Comparator.comparingLong(completion -> completion.startedAtNanos - reference));
        long latestFinish = completions.get(0).finishedAtNanos - reference;
        for (int index = 1; index < completions.size(); index++) {
            Printer.Completion completion = completions.get(index);
            long start = completion.startedAtNanos - reference;
            long finish = completion.finishedAtNanos - reference;
            // One printer processes jobs sequentially, so overlapping intervals imply distinct printers.
            if (start < latestFinish && start < finish) {
                return true;
            }
            latestFinish = Math.max(latestFinish, finish);
        }
        return false;
    }

    private static Thread workerThread(Runnable task, String name, Thread.UncaughtExceptionHandler handler) {
        Thread worker = new Thread(task, name);
        worker.setUncaughtExceptionHandler(handler);
        return worker;
    }

    private static void joinAll(List<Thread> workers) throws InterruptedException {
        for (Thread worker : workers) {
            worker.join();
        }
    }

    private static void cancelAndJoin(List<Thread> workers) {
        for (Thread worker : workers) {
            worker.interrupt();
        }

        boolean interrupted = false;
        for (Thread worker : workers) {
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException signal) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class Configuration {
        final int clients;
        final int printers;
        final int capacity;
        final int jobsPerClient;
        final long productionDelayMillis;
        final long printingDelayMillis;

        Configuration(String[] args) {
            if (args.length != 6) {
                throw new IllegalArgumentException("Expected six configuration arguments.");
            }
            try {
                clients = Integer.parseInt(args[0]);
                printers = Integer.parseInt(args[1]);
                capacity = Integer.parseInt(args[2]);
                jobsPerClient = Integer.parseInt(args[3]);
                productionDelayMillis = Long.parseLong(args[4]);
                printingDelayMillis = Long.parseLong(args[5]);
            } catch (NumberFormatException invalid) {
                throw new IllegalArgumentException("All configuration arguments must be integers.", invalid);
            }

            if (clients <= 0 || printers <= 0 || capacity <= 0) {
                throw new IllegalArgumentException("P, C, and K must be positive.");
            }
            if (jobsPerClient < 0 || productionDelayMillis < 0 || printingDelayMillis < 0) {
                throw new IllegalArgumentException("J and both delays must be nonnegative.");
            }
        }
    }
}

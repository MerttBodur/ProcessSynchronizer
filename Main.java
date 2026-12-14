import java.util.ArrayList;
import java.util.List;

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

        long completed = 0;
        for (Printer printer : printerTasks) {
            completed += printer.completions().size();
        }
        long expected = (long) configuration.clients * configuration.jobsPerClient;
        if (completed != expected) {
            throw new IllegalStateException("Expected " + expected + " completions, got " + completed);
        }
        System.out.printf("Completed %d of %d ordinary jobs.%n", completed, expected);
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

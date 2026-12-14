import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

final class Printer implements Runnable {
    private final BoundedPrintQueue queue;
    private final long printingDelayMillis;
    private final List<Completion> completions = new ArrayList<>();

    Printer(BoundedPrintQueue queue, long printingDelayMillis) {
        this.queue = queue;
        this.printingDelayMillis = printingDelayMillis;
    }

    @Override
    public void run() {
        try {
            while (true) {
                PrintJob job = queue.take();
                if (job.isStop()) {
                    return;
                }

                long startedAtNanos = System.nanoTime();
                if (printingDelayMillis > 0) {
                    Thread.sleep(printingDelayMillis);
                }
                completions.add(new Completion(job.getId(), startedAtNanos, System.nanoTime()));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Printer interrupted while processing jobs", interrupted);
        }
    }

    // The driver reads this only after joining the printer thread.
    List<Completion> completions() {
        return Collections.unmodifiableList(completions);
    }

    static final class Completion {
        final String jobId;
        final long startedAtNanos;
        final long finishedAtNanos;

        Completion(String jobId, long startedAtNanos, long finishedAtNanos) {
            this.jobId = jobId;
            this.startedAtNanos = startedAtNanos;
            this.finishedAtNanos = finishedAtNanos;
        }
    }
}

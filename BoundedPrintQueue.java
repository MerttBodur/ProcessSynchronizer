import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;

public class BoundedPrintQueue {
    private final Deque<PrintJob> jobs = new ArrayDeque<>();
    private final Semaphore empty;
    private final Semaphore full = new Semaphore(0, true);
    private final Semaphore mutex = new Semaphore(1, true);
    private final List<PrintJob> insertions = new ArrayList<>();
    private final List<PrintJob> removals = new ArrayList<>();
    private int peakSize;

    public BoundedPrintQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Queue capacity must be positive");
        }
        empty = new Semaphore(capacity, true);
    }

    public void put(PrintJob job) throws InterruptedException {
        Objects.requireNonNull(job, "job");
        empty.acquire();
        boolean inserted = false;
        try {
            mutex.acquire();
            try {
                jobs.addLast(job);
                inserted = true;
                peakSize = Math.max(peakSize, jobs.size());
                insertions.add(job);
            } finally {
                mutex.release();
            }
        } finally {
            if (inserted) {
                full.release();
            } else {
                empty.release();
            }
        }
    }

    public PrintJob take() throws InterruptedException {
        full.acquire();
        boolean removed = false;
        try {
            mutex.acquire();
            try {
                PrintJob job = jobs.removeFirst();
                removed = true;
                removals.add(job);
                return job;
            } finally {
                mutex.release();
            }
        } finally {
            if (removed) {
                empty.release();
            } else {
                full.release();
            }
        }
    }

    Audit snapshot() throws InterruptedException {
        mutex.acquire();
        try {
            return new Audit(insertions, removals, peakSize, jobs.size());
        } finally {
            mutex.release();
        }
    }

    static final class Audit {
        final List<PrintJob> insertions;
        final List<PrintJob> removals;
        final int peakSize;
        final int finalSize;

        Audit(List<PrintJob> insertions, List<PrintJob> removals, int peakSize, int finalSize) {
            this.insertions = Collections.unmodifiableList(new ArrayList<>(insertions));
            this.removals = Collections.unmodifiableList(new ArrayList<>(removals));
            this.peakSize = peakSize;
            this.finalSize = finalSize;
        }
    }
}

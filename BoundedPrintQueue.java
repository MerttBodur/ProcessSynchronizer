import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.Semaphore;

public class BoundedPrintQueue {
    private final Deque<PrintJob> jobs = new ArrayDeque<>();
    private final Semaphore empty;
    private final Semaphore full = new Semaphore(0, true);
    private final Semaphore mutex = new Semaphore(1, true);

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
}

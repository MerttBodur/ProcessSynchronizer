final class Client implements Runnable {
    private final BoundedPrintQueue queue;
    private final int clientId;
    private final int jobCount;
    private final long productionDelayMillis;

    Client(BoundedPrintQueue queue, int clientId, int jobCount, long productionDelayMillis) {
        this.queue = queue;
        this.clientId = clientId;
        this.jobCount = jobCount;
        this.productionDelayMillis = productionDelayMillis;
    }

    @Override
    public void run() {
        try {
            for (int index = 0; index < jobCount; index++) {
                if (productionDelayMillis > 0) {
                    Thread.sleep(productionDelayMillis);
                }
                queue.put(PrintJob.ordinary(clientId, index + 1));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Client interrupted while producing jobs", interrupted);
        }
    }
}

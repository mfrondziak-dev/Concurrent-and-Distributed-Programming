import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

public class ProducerConsumerLab4 {
	private interface Buffer {
		void put(int value) throws InterruptedException;

		int take() throws InterruptedException;
	}

	private static final class WaitNotifyBuffer implements Buffer {
		private int value;
		private boolean full;

		@Override
		public synchronized void put(int newValue) throws InterruptedException {
			while (full) {
				wait();
			}
			value = newValue;
			full = true;
			notifyAll();
		}

		@Override
		public synchronized int take() throws InterruptedException {
			while (!full) {
				wait();
			}
			int result = value;
			full = false;
			notifyAll();
			return result;
		}
	}

	private static final class JcuBuffer implements Buffer {
		private final BlockingQueue<Integer> queue = new ArrayBlockingQueue<>(1);

		@Override
		public void put(int value) throws InterruptedException {
			queue.put(value);
		}

		@Override
		public int take() throws InterruptedException {
			return queue.take();
		}
	}

	private static final class Result {
		private final long elapsedNanos;
		private final List<String> operations;

		private Result(long elapsedNanos, List<String> operations) {
			this.elapsedNanos = elapsedNanos;
			this.operations = operations;
		}
	}

	public static void main(String[] args) throws InterruptedException {
		int items = args.length > 0 ? Integer.parseInt(args[0]) : 20;
		long sleepMillis = args.length > 1 ? Long.parseLong(args[1]) : 0;
		int repetitions = args.length > 2 ? Integer.parseInt(args[2]) : 5;
		if (items <= 0 || sleepMillis < 0 || repetitions <= 0) {
			throw new IllegalArgumentException(
					"Użycie: java ProducerConsumerLab4 [liczbaElementów>0] [uśpienieMs>=0] [powtórzenia>0]");
		}

		System.out.printf("Elementy: %d, uśpienie każdego wątku: %d ms, powtórzenia: %d%n",
				items, sleepMillis, repetitions);
		runBenchmark("wait()/notifyAll()", WaitNotifyBuffer::new, items, sleepMillis, repetitions);
		runBenchmark("ArrayBlockingQueue (JCU)", JcuBuffer::new, items, sleepMillis, repetitions);
	}

	private static void runBenchmark(String name, Supplier<Buffer> bufferFactory, int items,
			long sleepMillis, int repetitions) throws InterruptedException {
		long totalNanos = 0;
		long minNanos = Long.MAX_VALUE;
		long maxNanos = Long.MIN_VALUE;
		List<String> operations = Collections.emptyList();

		for (int i = 0; i < repetitions; i++) {
			Result result = runOnce(bufferFactory.get(), items, sleepMillis);
			totalNanos += result.elapsedNanos;
			minNanos = Math.min(minNanos, result.elapsedNanos);
			maxNanos = Math.max(maxNanos, result.elapsedNanos);
			if (i == 0) {
				operations = result.operations;
			}
		}

		System.out.printf("%s: średnio %.3f ms (min %.3f ms, max %.3f ms)%n",
				name, totalNanos / (double) repetitions / 1_000_000,
				minNanos / 1_000_000.0, maxNanos / 1_000_000.0);
		System.out.println("Sekwencja: " + String.join(" -> ", operations));
	}

	private static Result runOnce(Buffer buffer, int items, long sleepMillis)
			throws InterruptedException {
		List<String> operations = Collections.synchronizedList(new ArrayList<>());
		List<Integer> consumed = new ArrayList<>();
		AtomicReference<Throwable> failure = new AtomicReference<>();

		Thread producer = new Thread(() -> {
			try {
				for (int i = 1; i <= items; i++) {
					operations.add("P(" + i + ")");
					buffer.put(i);
					sleep(sleepMillis);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				failure.compareAndSet(null, e);
			} catch (RuntimeException e) {
				failure.compareAndSet(null, e);
			}
		}, "Producent");

		Thread consumer = new Thread(() -> {
			try {
				for (int i = 0; i < items; i++) {
					int value = buffer.take();
					consumed.add(value);
					operations.add("K(" + value + ")");
					sleep(sleepMillis);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				failure.compareAndSet(null, e);
			} catch (RuntimeException e) {
				failure.compareAndSet(null, e);
			}
		}, "Konsument");

		long start = System.nanoTime();
		producer.start();
		consumer.start();
		producer.join();
		consumer.join();
		long elapsed = System.nanoTime() - start;

		Throwable error = failure.get();
		if (error != null) {
			throw new IllegalStateException("Wątek producenta lub konsumenta zakończył się błędem", error);
		}
		if (consumed.size() != items) {
			throw new IllegalStateException("Konsument nie odebrał wszystkich elementów");
		}
		for (int i = 0; i < items; i++) {
			if (consumed.get(i) != i + 1) {
				throw new IllegalStateException("Niepoprawna kolejność elementów: " + consumed);
			}
		}
		return new Result(elapsed, new ArrayList<>(operations));
	}

	private static void sleep(long sleepMillis) throws InterruptedException {
		if (sleepMillis > 0) {
			Thread.sleep(sleepMillis);
		}
	}
}

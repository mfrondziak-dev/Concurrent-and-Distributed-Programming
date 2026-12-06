// PKmon.java

class Producent extends Thread {
	private Bufor _buf;

	public Producent(Bufor buf) {
	  _buf = buf;
	}

	public void run() {
	  try {
		for (int i = 0; i < 100; ++i) {
		  _buf.put(i);
		}
	  } catch (InterruptedException e) {
		Thread.currentThread().interrupt();
	  }
	}
}
		
class Konsument extends Thread {
	private Bufor _buf;

	public Konsument(Bufor buf) {
	  _buf = buf;
	}

	public void run() {
	  try {
		for (int i = 0; i < 100; ++i) {
		  System.out.println(_buf.get());
		}
	  } catch (InterruptedException e) {
		Thread.currentThread().interrupt();
	  }
	}
}
		
class Bufor {
  private int value;
  private boolean full;

  public synchronized void put(int i) throws InterruptedException {
	while (full) {
	  wait();
	}
	value = i;
	full = true;
	notifyAll();
  }

  public synchronized int get() throws InterruptedException {
	while (!full) {
	  wait();
	}
	int result = value;
	full = false;
	notifyAll();
	return result;
  }
}

public class PKmon {
  public static void main(String[] args) throws InterruptedException {
	Bufor buf = new Bufor();
	Producent producent = new Producent(buf);
	Konsument konsument = new Konsument(buf);

	producent.start();
	konsument.start();

	producent.join();
	konsument.join();
  }
}

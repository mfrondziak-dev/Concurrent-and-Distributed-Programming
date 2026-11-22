class Sync {
	private int tura = 1;

	synchronized void wypisz(int numer) throws InterruptedException {
		while (tura != numer) {
			wait();
		}
		System.out.println(numer);
		tura = numer == 1 ? 2 : 1;
		notifyAll();
	}
}

class T1 extends Thread {
	private final Sync sync;

	T1(Sync sync) {
		this.sync = sync;
	}

	@Override
	public void run() {
		for (int i = 0; i < Tury.LICZBA_TUR; i++) {
			try {
				sync.wypisz(1);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}
}

class T2 extends Thread {
	private final Sync sync;

	T2(Sync sync) {
		this.sync = sync;
	}

	@Override
	public void run() {
		for (int i = 0; i < Tury.LICZBA_TUR; i++) {
			try {
				sync.wypisz(2);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}
}

class Tury {
	static final int LICZBA_TUR = 10;

	public static void main(String[] args) throws InterruptedException {
		Sync s = new Sync();
		T1 t1 = new T1(s);
		T2 t2 = new T2(s);
		t1.start();
		t2.start();
		t1.join();
		t2.join();
	}
}

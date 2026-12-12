use std::str;
use std::thread;
use std::thread::*;
use std::sync::mpsc::*;
use std::sync::*;
use std::time::Duration;

type Job = Box<dyn FnOnce() + Send>;

fn main() {
    //let listener = TcpListener::bind("127.0.0.1:1232").unwrap();

    //for stream in listener.incoming() {
    //    handle_connection(stream.unwrap());
    //}
    let thread_pool = ThreadPool::new(10);
    let func = |id: u32| {
        println!("job {}: sleeping for 5 seconds...", id);
        sleep(Duration::new(5, 0));
        println!("job {}: waking up!", id);
    };

    for idx in 0..5 {
        thread_pool.send(Box::new(move || {
            func(idx);
        }));
    }
}

pub struct ThreadPool {
    num_threads: usize,
    tx: Option<Sender<Job>>,
    workers: Vec<Worker>
}

impl ThreadPool {
    pub fn new(num_threads: usize) -> Self {
        let mut workers = Vec::with_capacity(num_threads);
        let (tx, rx) = mpsc::channel();
        let wrapped_rx = Arc::new(Mutex::new(rx));

        for id in 0..num_threads {
            workers.push(Worker::new(id, Arc::clone(&wrapped_rx)));
        }

        ThreadPool {
            num_threads: num_threads,
            tx: Some(tx),
            workers: workers
        }
    }

    pub fn send(&self, job: Job) {
        self.tx.as_ref().unwrap().send(job);
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("drop threadpool");
        drop(self.tx.take());
        for worker in self.workers.drain(..) {
            println!("shutting down thread {}", worker.id);
            worker.handle.join();
        }
    }
}


struct Worker {
    pub id: usize,
    pub handle: JoinHandle<()>
}

impl Worker {
    pub fn new(id: usize, rx: Arc<Mutex<Receiver<Job>>>) -> Self {
        let handle = thread::spawn(move || {
            loop {
                let message = rx.lock().unwrap().recv();
                match message {
                    Ok(f) => {
                        println!("worker {} got a job", id);
                        f();
                    },
                    Err(_) => {
                        println!("worker {} got cancelled", id);
                        break;
                    }
                }
            }
        });

        Self {
            id,
            handle
        }
    }
}

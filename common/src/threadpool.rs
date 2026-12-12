use std::thread;
use std::thread::{JoinHandle};

use std::sync::mpsc;
use std::sync::mpsc::{Sender, Receiver};

use std::sync::{Arc, Mutex};

type Job = Box<dyn FnOnce() + Send>;

pub struct ThreadPool {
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
            tx: Some(tx),
            workers: workers
        }
    }

    pub fn send(&self, job: Job) {
        self.tx.as_ref().unwrap().send(job).unwrap();
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("drop threadpool");
        drop(self.tx.take());
        for worker in self.workers.drain(..) {
            println!("shutting down thread {}", worker.id);
            worker.handle.join().unwrap();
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

use std::thread::sleep;
use std::time::Duration;

use common::threadpool::ThreadPool;

pub fn main() {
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

#ifndef __MY_THREADPOOL_H__
#define __MY_THREADPOOL_H__
#include <iostream>
#include <functional>
#include <memory>
#include <thread>
#include <future>
#include <mutex>
#include <condition_variable>
#include <vector>

class threadpool {
    public:
        using ptr = std::shared_ptr<threadpool>;
        using functor = std::function<void(void)>;
        threadpool(int count = 1): _stop(false) {
            for(int i = 0; i < count; i++) {
                _threads.emplace_back(&threadpool::entry, this);
            }
        }
        void stop() {
            if(_stop == true) return;
            _stop = true;
            _cv.notify_all();
            for(auto& task : _threads) {
                task.join();
            }
        }
        ~threadpool() {
            stop();
        }
        template<typename f, typename ...Args>
        auto push(f&& func, Args&& ...args) -> std::future<decltype(func(args...))> {
            using return_type = decltype(func(args...));
            auto tmp_func = std::bind(std::forward<f>(func), std::forward<Args>(args)...); // 完美转发机制
            auto task = std::make_shared<std::packaged_task<return_type()>>(tmp_func);
            std::future<return_type> fu = task->get_future();
            {
                std::unique_lock<std::mutex> lock(_mu);
                _pool.push_back([task](){(*task)();});
                _cv.notify_one();
            }
            return fu;
        }
    private:
        void entry() {
            while(!_stop) {
                std::vector<functor> _tmppool;
                {
                    std::unique_lock<std::mutex> lock(_mu);
                    _cv.wait(lock, [this](){
                        return _stop || !_pool.empty();
                    });
                    _tmppool.swap(_pool);
                }
                for(auto& task : _tmppool) {
                    task();
                }
            } 
        }
        std::atomic<bool> _stop;
        std::vector<functor> _pool;
        std::mutex _mu;
        std::condition_variable _cv;
        std::vector<std::thread> _threads;
};
#endif

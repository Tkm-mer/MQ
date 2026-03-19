#ifndef __MY_CONSUMER_H__
#define __MY_CONSUMER_H__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <vector>

namespace mq {
    using ConsumerCallBack = std::function<void(const std::string, const BaicAttribute* ba, const std::string)>;
    struct Consumer {
        using ptr = std::shared_ptr<Consumer>;
        std::string tag;
        std::string qname;
        bool auto_ack;
        ConsumerCallBack callback;
        Consumer() {
            DLOG("new consumer: %p", this);
        }
        Consumer(const std::string& _ctag, const std::string& _qname, bool _auto_ack, const ConsumerCallBack& cc)
        :tag(_ctag), qname(_qname), auto_ack(_auto_ack), callback(cc) {
            DLOG("new consumer: %p", this);
        }
        ~Consumer() {
            DLOG("del consumer: %p", this);
        }
    };
    class QueueConsumer {
        public:
            using ptr = std::shared_ptr<QueueConsumer>;
            QueueConsumer(const std::string& qname): _qname(qname), _rr_seq(0){}
            Consumer::ptr create(const std::string& ctag, const std::string& qname, bool auto_ack, const ConsumerCallBack& cc) {
                std::unique_lock<std::mutex> lock(_mutex);
                for(auto& s : _consumers) {
                    if(s->tag == ctag) {
                        return Consumer::ptr();
                    }
                }
                auto consumer = std::make_shared<Consumer>(ctag, qname, auto_ack, cc);
                _consumers.push_back(consumer);
                return consumer;
            }
            void remove(const std::string& ctag) {
                std::unique_lock<std::mutex> lock(_mutex);
                for(auto it = _consumers.begin(); it != _consumers.end(); it++) {
                    if((*it)->tag == ctag) {
                        _consumers.erase(it);
                        return;
                    }
                }
                return;
            }
            Consumer::ptr choose() {
                std::unique_lock<std::mutex> lock(_mutex);
                if(_consumers.size() == 0) {
                    return Consumer::ptr();
                }
                int idx = _rr_seq % _consumers.size();
                _rr_seq++;
                return _consumers[idx];
            }
            bool empty() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _consumers.size() == 0;
            }
            bool exists(const std::string ctag) {
                std::unique_lock<std::mutex> lock(_mutex);
                for(auto& s : _consumers) {
                    if(s->tag == ctag) {
                        return true;
                    }
                }
                return false;
            }
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                _consumers.clear();
                _rr_seq = 0;
            }
        private:
            std::string _qname;
            std::mutex _mutex;
            uint64_t _rr_seq;
            std::vector<Consumer::ptr> _consumers;
    };
    class ConsumerManager {
        public:
            using ptr = std::shared_ptr<ConsumerManager>;
            ConsumerManager() {}
            void initQueueConsumer(const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(qname);
                if(it != _qconsumers.end()) {
                    return;
                }
                auto qconsumer = std::make_shared<QueueConsumer>(qname);
                _qconsumers.insert(make_pair(qname, qconsumer));
            }
            void destoryQueueConsumer(const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                _qconsumers.erase(qname);
            }
            Consumer::ptr create(const std::string& ctag, const std::string& qname, bool auto_ack, const ConsumerCallBack& cc) {
                QueueConsumer::ptr qp;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _qconsumers.find(qname);
                    if(it == _qconsumers.end()) {
                        DLOG("没有找到队列: %s的消费者管理句柄!", qname.c_str());
                        return Consumer::ptr();
                    }
                    qp = it->second;
                }
                return qp->create(ctag, qname, auto_ack, cc);
            }
            void remove(const std::string& ctag, const std::string& qname) {
                QueueConsumer::ptr qp;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _qconsumers.find(qname);
                    if(it == _qconsumers.end()) {
                        DLOG("没有找到队列: %s的消费者管理句柄!", qname.c_str());
                        return;
                    }
                    qp = it->second;
                }
                return qp->remove(ctag);
            }
            Consumer::ptr choose(const std::string& qname) {
                QueueConsumer::ptr qp;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _qconsumers.find(qname);
                    if(it == _qconsumers.end()) {
                        DLOG("没有找到队列: %s的消费者管理句柄!", qname.c_str());
                        return Consumer::ptr();
                    }
                    qp = it->second;
                }
                return qp->choose();
            }
            bool empty(const std::string& qname) {
                QueueConsumer::ptr qp;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _qconsumers.find(qname);
                    if(it == _qconsumers.end()) {
                        DLOG("没有找到队列: %s的消费者管理句柄!", qname.c_str());
                        return false;
                    }
                    qp = it->second;
                }
                return qp->empty();
            }
            bool exists(const std::string& ctag, const std::string& qname) {
                QueueConsumer::ptr qp;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _qconsumers.find(qname);
                    if(it == _qconsumers.end()) {
                        DLOG("没有找到队列: %s的消费者管理句柄!", qname.c_str());
                        return false;
                    }
                    qp = it->second;
                }
                return qp->exists(ctag);
            }
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                _qconsumers.clear();
            }
        private:
            std::mutex _mutex;
            std::unordered_map<std::string, QueueConsumer::ptr> _qconsumers;
    };
}


#endif
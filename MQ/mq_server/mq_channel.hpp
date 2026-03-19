#ifndef __MY_CHANNEL_H__
#define __MY_CHANNEL_H__
#include "mq_binding.hpp"
#include "muduo/net/Callbacks.h"
#include "muduo/net/TcpConnection.h"
#include "muduo/proto/codec.h"
#include "muduo/proto/dispatcher.h"

#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/mq_threadpool.hpp"
#include "mq_consumer.hpp"
#include "mq_host.hpp"
#include "mq_route.hpp"
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace mq {
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using openChannelRequestPtr = std::shared_ptr<openChannelRequest>;
    using closeChannelRequestPtr = std::shared_ptr<closeChannelRequest>;
    using declareExchangeRequestPtr = std::shared_ptr<declareExchangeRequest>;
    using deleteExchangeRequestPtr = std::shared_ptr<deleteExchangeRequest>;
    using declareQueueRequestPtr = std::shared_ptr<declareQueueRequest>;
    using deleteQueueRequestPtr = std::shared_ptr<deleteQueueRequest>;
    using queueBindRequestPtr = std::shared_ptr<queueBindRequest>;
    using queueUnBindRequestPtr = std::shared_ptr<queueUnBindRequest>;
    using basicPublishRequestPtr = std::shared_ptr<basicPublishRequest>;
    using basicAckRequestPtr = std::shared_ptr<basicAckRequest>;
    using basicConsumeRequestPtr = std::shared_ptr<basicConsumeRequest>;
    using basicCancelRequestPtr = std::shared_ptr<basicCancelRequest>;
    class Channel {
        public:
        using ptr = std::shared_ptr<Channel>;
        Channel(const std::string& id, 
            const VirtualHost::ptr& host, 
            const ConsumerManager::ptr& cmp, 
            const ProtobufCodecPtr& codec, 
            const muduo::net::TcpConnectionPtr& conn, 
            const threadpool::ptr& pool):
            _cid(id), _conn(conn), _codec(codec), _cmp(cmp), _host(host), _pool(pool) {
                DLOG("new Channel: %p", this);
            }
        ~Channel() {
            if(_consumer.get() != nullptr) {
                _cmp->remove(_consumer->tag, _consumer->qname);
            }
            DLOG("del Channel: %p", this);
        }
        // 声明和删除交换机
        void declareExchange(const declareExchangeRequestPtr& req) {
            bool flag = _host->declareExchange(req->exchange_name(), req->exchange_type(), req->durable(), req->auto_delete(), req->args());
            return basicResponse(flag, req->rid(), req->cid());
        }
        void deleteExchange(const deleteExchangeRequestPtr& req) {
            _host->deleteExchange(req->exchange_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 声明和删除队列
        void declareQueue(const declareQueueRequestPtr& req) {
            bool flag = _host->declareQueue(req->queue_name(), 
            req->durable(), req->exclusive(), req->auto_delete(), req->args());
            if(flag == false) {
                DLOG("Declare queue failed: %s", req->queue_name().c_str());
                return basicResponse(false, req->rid(), req->cid());   
            }
            _cmp->initQueueConsumer(req->queue_name()); // 初始化队列的消费者管理句柄
            return basicResponse(true, req->rid(), req->cid());
        }
        void deleteQueue(const deleteQueueRequestPtr& req) {
            _cmp->destoryQueueConsumer(req->queue_name());
            _host->deleteQueue(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 绑定和解除绑定
        void queueBind(const queueBindRequestPtr& req) {
            bool ret = _host->bind(req->exchange_name(), req->queue_name(), req->binding_key());
            return basicResponse(ret, req->rid(), req->cid());
        }
        void queueUnBind(const queueUnBindRequestPtr& req) {
            _host->unbind(req->exchange_name(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 消息的发布
        void basicPublish(const basicPublishRequestPtr& req) {
            auto ep = _host->selectExchange(req->exchange_name());
            if(ep.get() == nullptr) {
                return basicResponse(false, req->rid(), req->cid());
            }
            MsgQueueBindingMap mqbm = _host->exchangeBindings(req->exchange_name());
            BaicAttribute* attribute = nullptr;
            std::string routing_key;
            // 判断是不是存在的属性
            if(req->has_attribute()) {
                attribute = req->mutable_attribute();
                routing_key = attribute->routing_key();
            }
            for(auto& s : mqbm) {
                // 路由交换
                if(Router::route(ep->type, routing_key, s.second->binding_key))
                {
                    // 将消息添加进队列
                    DLOG("Publishing message to queue: %s", s.first.c_str());
                    _host->basicPublish(s.first, attribute, req->body());
                    // 向线程池添加了一个消费的线程
                    auto task = std::bind(&Channel::consume, this, s.first);
                    _pool->push(task);
                }
            }
            
            return basicResponse(true, req->rid(), req->cid());
        }
        // 消息的确认
        void basicAck(const basicAckRequestPtr& req) {
            _host->basicAck(req->queue_name(), req->message_id());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 订阅队列消息
        void basicConsume(const basicConsumeRequestPtr& req) {
            bool flag = _host->existsQueue(req->queue_name());
            if(flag == false) {
                return basicResponse(false, req->rid(), req->cid());
            }
            auto s = std::bind(&Channel::callback, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
            _consumer = _cmp->create(req->consumer_tag(), req->queue_name(), req->auto_ack(), s);
            return basicResponse(true, req->rid(), req->cid());
        }
        // 取消订阅
        void basicCancel(const basicCancelRequestPtr& req) {
            _cmp->remove(req->consumer_tag(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        private:
            void callback(const std::string tag, const BaicAttribute *bp, const std::string &body) {
                basicConsumeResponse resp;
                resp.set_cid(_cid);
                resp.set_body(body);
                resp.set_consumer_tag(tag);
                if(bp) {
                    resp.mutable_attribute()->set_id(bp->id());
                    resp.mutable_attribute()->set_delivery_mode(bp->delivery_mode());
                    resp.mutable_attribute()->set_routing_key(bp->routing_key());
                }
                _codec->send(_conn, resp);
            }
            void basicResponse(bool ok, const std::string& rid, const std::string& cid) {
                basicCommonResponse bcr;
                bcr.set_ok(ok);
                bcr.set_rid(rid);
                bcr.set_cid(cid);
                _codec->send(_conn, bcr);
            }  
            void consume(const std::string& qname) {
                // 指定队列消费信息
                MessagePtr mp = _host->basicConsume(qname);
                if(mp.get() == nullptr) {
                    DLOG("执行消费任务失败，%s队列里面没有消息！", qname.c_str());
                    return;
                }
                Consumer::ptr c = _cmp->choose(qname);
                if(c.get() == nullptr) {
                    DLOG("执行消费任务失败了，%s队列里面没有消费者！", qname.c_str());
                    return;
                }
                c->callback(c->tag, mp->mutable_payload()->mutable_attribute(), mp->payload().body());
                if(c->auto_ack) {
                    _host->basicAck(qname, mp->payload().attribute().id());
                }
            } 
            std::string _cid;
            Consumer::ptr _consumer;
            muduo::net::TcpConnectionPtr _conn;
            ProtobufCodecPtr _codec;
            ConsumerManager::ptr _cmp;
            VirtualHost::ptr _host;
            threadpool::ptr _pool;
    };
    class ChannelManager {
        public:
            using ptr = std::shared_ptr<ChannelManager>;
            ChannelManager(){}
            bool openChannel(const std::string& id,
            const VirtualHost::ptr& host,
            const ConsumerManager::ptr& cmp,
            const ProtobufCodecPtr& codec,
            const muduo::net::TcpConnectionPtr& conn,
            const threadpool::ptr& pool) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _channels.find(id);
                if(it != _channels.end()) {
                    DLOG("信道%s已经存在了！", id.c_str());
                    return false;
                }
                auto channel = std::make_shared<Channel>(id, host, cmp, codec, conn, pool);
                _channels.insert(std::make_pair(id, channel));
                DLOG("Successfully opened channel: %s", id.c_str());
                return true;
            }
            void closeChannel(const std::string& id) {
                std::unique_lock<std::mutex> lock(_mutex);
                _channels.erase(id);
            }
            Channel::ptr getChannel(const std::string& id) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _channels.find(id);
                if(it == _channels.end()) {
                    return Channel::ptr();
                }
                return it->second;
            }
        private:
            std::mutex _mutex;
            std::unordered_map<std::string, Channel::ptr> _channels;
    };
}
#endif
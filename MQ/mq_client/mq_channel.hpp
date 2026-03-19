#ifndef __MY_CHANNEL_H__
#define __MY_CHANNEL_H__
#include "muduo/net/TcpConnection.h"
#include "muduo/proto/codec.h"
#include "muduo/proto/dispatcher.h"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "mq_consumer.hpp"
#include <cstddef>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/map.h>
#include <google/protobuf/message.h>
#include <iostream>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <string>
#include <unordered_map>
#include <utility>
namespace mq {
    typedef std::shared_ptr<google::protobuf::Message> MessagePtr;
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using basicConsumeResponsePtr = std::shared_ptr<basicConsumeResponse>;
    using basicCommonResponsePtr = std::shared_ptr<basicCommonResponse>;
    class Channel {
        public:
            using ptr = std::shared_ptr<Channel>;
            Channel(const muduo::net::TcpConnectionPtr& conn, const ProtobufCodecPtr& codec) :_cid(UUIDHelper::uuid()), _conn(conn), _codec(codec) {}
            ~Channel() {basicCancel();}
            std::string cid() {return _cid;}
            bool openChannel() {
                std::string rid = UUIDHelper::uuid();
                openChannelRequest req;
                req.set_rid(rid);
                req.set_cid(_cid);
                _codec->send(_conn, req);
                basicCommonResponsePtr resp = waitResponse(rid);
                return resp->ok();
            }
            void closeChannel() {
                std::string rid = UUIDHelper::uuid();
                closeChannelRequest req;
                req.set_rid(rid);
                req.set_cid(_cid);
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            bool declareExchange(const std::string& name, 
                ExchangeType type, 
                bool durable, 
                bool auto_delete, 
                google::protobuf::Map<std::string, std::string>& args) {
                std::string rid = UUIDHelper::uuid();
                declareExchangeRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_auto_delete(auto_delete);
                req.set_durable(durable);
                req.set_exchange_name(name);
                req.set_exchange_type(type);
                req.mutable_args()->swap(args);
                _codec->send(_conn, req);
                basicCommonResponsePtr resp = waitResponse(rid);
                return resp->ok();
            }
            void deleteExchange(const std::string& name) {
                std::string rid = UUIDHelper::uuid();
                deleteExchangeRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_exchange_name(name);
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            bool declareQueue(const std::string& name, 
                bool durable, 
                bool exclusive,
                bool auto_delete,
                google::protobuf::Map<std::string, std::string>& args) {
                std::string rid = UUIDHelper::uuid();
                declareQueueRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_durable(durable);
                req.set_auto_delete(auto_delete);
                req.set_queue_name(name);
                req.set_exclusive(exclusive);
                req.mutable_args()->swap(args);
                _codec->send(_conn, req);
                basicCommonResponsePtr resp = waitResponse(rid);
                return resp->ok();
            }
            void deleteQueue(const std::string& name) {
                std::string rid = UUIDHelper::uuid();
                deleteQueueRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_queue_name(name);
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            bool queueBind(
                const std::string& ename, 
                const std::string& qname, 
                const std::string& key) {
                std::string rid = UUIDHelper::uuid();
                queueBindRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_exchange_name(ename);
                req.set_queue_name(qname);
                req.set_binding_key(key);
                _codec->send(_conn, req);
                basicCommonResponsePtr resp = waitResponse(rid);
                return resp->ok();
            }
            void queueUnBind(const std::string& ename, const std::string& qname) {
                std::string rid = UUIDHelper::uuid();
                queueUnBindRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_exchange_name(ename);
                req.set_queue_name(qname);
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            void basicPublish(
                const std::string& ename,
                const BaicAttribute* ba, 
                const std::string& body) {
                std::string rid = UUIDHelper::uuid();
                basicPublishRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_body(body);
                req.set_exchange_name(ename);
                if(ba != nullptr) {
                    req.mutable_attribute()->set_id(ba->id());
                    req.mutable_attribute()->set_delivery_mode(ba->delivery_mode());
                    req.mutable_attribute()->set_routing_key(ba->routing_key());
                }
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            void basicAck(const std::string& msgid) {
                if(_consumer.get() == nullptr) {
                    DLOG("消息确认的时候，没有找到消费者");
                    return ;
                }
                std::string rid = UUIDHelper::uuid();
                basicAckRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_message_id(msgid);
                req.set_queue_name(_consumer->qname);
                _codec->send(_conn, req);
                waitResponse(rid);
                return ;
            }
            void basicCancel() {
                if(_consumer.get() == nullptr) {
                    return;
                }
                std::string rid = UUIDHelper::uuid();
                basicCancelRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_consumer_tag(_consumer->tag);
                req.set_queue_name(_consumer->qname);
                _codec->send(_conn, req);
                waitResponse(rid);
                _consumer.reset(); // 释放当前所管理的对象
                return ;
            }
            bool basicConsume(
                const std::string& consumer_tag, 
                const std::string& qname,
                bool auto_ack,
                const ConsumerCallBack& ccb) {
                if(_consumer.get() != nullptr) {
                    DLOG("当前的信道已经订阅了其他的队列消息！");
                    return false;
                }
                std::string rid = UUIDHelper::uuid();
                basicConsumeRequest req;
                req.set_cid(_cid);
                req.set_rid(rid);
                req.set_auto_ack(auto_ack);
                req.set_consumer_tag(consumer_tag);
                req.set_queue_name(qname);
                _codec->send(_conn, req);

                basicCommonResponsePtr resp = waitResponse(rid);
                if(resp->ok() == false) {
                    DLOG("添加订阅失败了！");
                    return false;
                }
                _consumer = std::make_shared<Consumer>(consumer_tag, qname, auto_ack, ccb);
                return true;
            }
        public:
            void putBasicResponse(const basicCommonResponsePtr& resp) {
                std::unique_lock<std::mutex> lock(_mutex);
                _basic_resp.insert(std::make_pair(resp->rid(), resp));
                _cv.notify_all();
            }
            void consume(const basicConsumeResponsePtr& resp) {
                if(_consumer.get() == nullptr) {
                    DLOG("消息处理的时候哦，没有找到订阅者！");
                    return;
                }
                if(resp->consumer_tag() != _consumer->tag) {
                    DLOG("收到的推送消息的消费者标识和当前信道的消费者标识不一样！");
                    return;
                }
                _consumer->callback(resp->consumer_tag(), resp->mutable_attribute(), resp->body());
            }
        private:
            basicCommonResponsePtr waitResponse(const std::string& rid) {
                std::unique_lock<std::mutex> lock(_mutex);
                _cv.wait(lock, [&rid, this]() {
                    return _basic_resp.find(rid) != _basic_resp.end();
                });
                // 这里使用的条件变量来保持同步性
                basicCommonResponsePtr basic_resp = _basic_resp[rid];
                _basic_resp.erase(rid);
                return basic_resp;
            }
        private:
            std::string _cid;
            muduo::net::TcpConnectionPtr _conn;
            ProtobufCodecPtr _codec;
            Consumer::ptr _consumer;
            std::mutex _mutex;
            std::condition_variable _cv;
            std::unordered_map<std::string, basicCommonResponsePtr> _basic_resp;
    };
    class ChannelManager {
        public: 
            using ptr = std::shared_ptr<ChannelManager>;
            ChannelManager() {}
            Channel::ptr create(const muduo::net::TcpConnectionPtr& conn,
            const ProtobufCodecPtr& codec) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto channel = std::make_shared<Channel>(conn, codec);
                _channels.insert(std::make_pair(channel->cid(), channel));
                return channel;
            }
            void remove(const std::string& cid) {
                std::unique_lock<std::mutex> lock(_mutex);
                _channels.erase(cid);
            }
            Channel::ptr get(const std::string& cid) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _channels.find(cid);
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
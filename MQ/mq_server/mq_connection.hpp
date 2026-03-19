#ifndef __M_CONNECTION_H__
#define __M_CONNECTION_H__
#include "mq_channel.hpp"
#include "mq_consumer.hpp"
#include "mq_host.hpp"
#include "muduo/net/Callbacks.h"
#include "muduo/net/TcpConnection.h"
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace mq {
    class Connection {
        public:
        using ptr = std::shared_ptr<Connection>;
            Connection(const VirtualHost::ptr& host, 
            const ConsumerManager::ptr& cmp, 
            const ProtobufCodecPtr& codec, 
            const muduo::net::TcpConnectionPtr& conn, 
            const threadpool::ptr& pool): _conn(conn),_codec(codec),_cmp(cmp),_host(host),_pool(pool), _channels(std::make_shared<ChannelManager>()){}
            void openChannel(const openChannelRequestPtr& req) {
                bool ret = _channels->openChannel(req->cid(), _host, _cmp, _codec, _conn, _pool);
                if(ret == false) {
                    DLOG("创建信道失败了，信道id重复了！");
                    return basicRseponse(false, req->rid(), req->cid());
                }
                DLOG("创建%s信道成功了！", req->cid().c_str());
                return basicRseponse(true, req->rid(), req->cid());
            }
            void closeChannel(const closeChannelRequestPtr& req) {
                _channels->closeChannel(req->cid());
                return basicRseponse(true, req->rid(), req->cid());
            }
            Channel::ptr getChannel(const std::string& id) {
                return _channels->getChannel(id);
            }
        private:
            void basicRseponse(bool ok, const std::string& rid, const std::string& cid) {
                basicCommonResponse bcr;
                bcr.set_ok(ok);
                bcr.set_rid(rid);
                bcr.set_cid(cid);
                _codec->send(_conn, bcr);
            }
        private:
            muduo::net::TcpConnectionPtr _conn;
            ProtobufCodecPtr _codec;
            ConsumerManager::ptr _cmp;
            VirtualHost::ptr _host;
            threadpool::ptr _pool;
            ChannelManager::ptr _channels;
    };
    class ConnectionManager {
        public:
            using ptr = std::shared_ptr<ConnectionManager>;
            ConnectionManager() {}
            void newConnection(const VirtualHost::ptr& host, 
            const ConsumerManager::ptr& cmp, 
            const ProtobufCodecPtr& codec, 
            const muduo::net::TcpConnectionPtr& conn, 
            const threadpool::ptr& pool){
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _conns.find(conn);
                if(it != _conns.end()) {
                    return;
                }
                Connection::ptr cp = std::make_shared<Connection>(host, cmp, codec, conn, pool);
                _conns.insert(std::make_pair(conn, cp));
            }
            void delConnection(const muduo::net::TcpConnectionPtr& conn) {
                std::unique_lock<std::mutex> lock(_mutex);
                _conns.erase(conn);
            }
            Connection::ptr getConnection(const muduo::net::TcpConnectionPtr& conn) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _conns.find(conn);
                if(it == _conns.end()) {
                    return Connection::ptr();
                }
                return it->second;
            }
        private:
            std::mutex _mutex;
            std::unordered_map<muduo::net::TcpConnectionPtr, Connection::ptr> _conns;
    };
}
#endif
#ifndef __MY_HOST_H__
#define __MY_HOST_H__
#include "mq_exchange.hpp"
#include "mq_message.hpp"
#include "mq_binding.hpp"
#include "mq_queue.hpp"

namespace mq {
    class VirtualHost {
        public:
        using ptr = std::shared_ptr<VirtualHost>;
        VirtualHost(const std::string& hname, const std::string& basedir, const std::string& dbfile) : host_name(hname), 
        _msq(std::make_shared<MsgQueueManger>(dbfile)), _ms(std::make_shared<MessageManager>(basedir)), _ex(std::make_shared<ExchangeManager>(dbfile)),
        _bd(std::make_shared<BindingManager>(dbfile)){
            QueueMap temp = _msq->allQueues();
            for(auto& q : temp) {
                _ms->initQueueMessage(q.first);
            }
        }
        bool declareExchange(const std::string& _name, ExchangeType _type, bool durable, bool auto_delete, 
            const google::protobuf::Map<std::string, std::string>& args) 
        {
            return _ex->declareExchange(_name, _type, durable, auto_delete, args); 
        }
        void deleteExchange(const std::string& name) {
            _bd->remveExchangeBindings(name);
            return _ex->deleteExchange(name);
        }
        bool existsExchange(const std::string& name) {
            return _ex->exists(name);
        }
        Exchange::ptr selectExchange(const std::string& name) {
            return _ex->selectExchange(name);
        }
        bool declareQueue(const std::string& _name, bool _durable, bool _exclusive, bool _auto_delete,
            const google::protobuf::Map<std::string, std::string>& _args)
        {
            // 初始化队列的消息
            _ms->initQueueMessage(_name);
            return _msq->declareQueue(_name, _durable, _exclusive, _auto_delete, _args);
        }
        void deleteQueue(const std::string& name) {
            _ms->destoryQueueMessage(name);
            _bd->removeMsgQueueBindings(name);
            return _msq->deleteQueue(name);
        }
        bool existsQueue(const std::string& name) {
            return _msq->exists(name);
        }
        QueueMap allQueues() {
            return _msq->allQueues();
        }
        bool bind(const std::string& ename, const std::string& qname, const std::string& key) {
            Exchange::ptr ex = _ex->selectExchange(ename);
            if(ex.get() == nullptr) {
                DLOG("绑定队列失败了，交换机%s不存在！", ename.c_str());
                return false;
            }
            MsgQueue::ptr ms = _msq->selectQueue(qname);
            if(ms.get() == nullptr) {
                DLOG("绑定队列失败了，队列%s不存在了！", qname.c_str());
                return false;
            }
            return _bd->bind(ename, qname, key, ex->durable && ms->durable);
        }
        void unbind(const std::string& ename, const std::string& qname) {
            return _bd->unBind(ename, qname);
        }
        MsgQueueBindingMap exchangeBindings(const std::string& ename) {
            return _bd->getExchangeBindings(ename);
        }
        bool existsBinding(const std::string& ename, const std::string& qname) {
            return _bd->exists(ename, qname);
        }
        bool basicPublish(const std::string name, BaicAttribute *ba, const std::string& body) {
            MsgQueue::ptr mq = _msq->selectQueue(name);
            if(mq.get() == nullptr) {
                DLOG("发布消息失败，队列%s不存在了", name.c_str());
                return false;
            }
            return _ms->insert(name, ba, body, mq->durable);
        }
        MessagePtr basicConsume(const std::string& name) {
            return _ms->front(name);
        }
        void basicAck(const std::string& qname, const std::string& id) {
            return _ms->ack(qname, id);
        }
        void clear() {
            _msq->clear();
            _ms->clear();
            _ex->clear();
            _bd->clear();
        }
        private:
            std::string host_name;
            MsgQueueManger::ptr _msq;
            MessageManager::ptr _ms;
            ExchangeManager::ptr _ex;
            BindingManager::ptr _bd;
    };
}
#endif
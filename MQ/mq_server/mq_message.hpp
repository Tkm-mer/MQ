#ifndef __MY_MSG_H__
#define __MY_MSG_H__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <list>


namespace mq {
    #define DATAFILE_SUBFIX ".mqd"
    #define TEMPFILE_SUBFIX ".mqd.tmp"
    using MessagePtr = std::shared_ptr<mq::Message>;

    class MessageMapper {
        public:
            MessageMapper(std::string& basedir, const std::string& qname) : _qname(qname) {
                if(basedir.back() != '/') basedir += "/";
                _datafile = basedir + qname + DATAFILE_SUBFIX;
                _tmpfile = basedir + qname + TEMPFILE_SUBFIX;
                if(FileHelper(basedir).exist() == false) {
                    assert(FileHelper::createDirectory(basedir));
                }
                createMsgFile();
            }
            bool createMsgFile() {
                if(FileHelper(_datafile).exist() == true) {
                    return true;
                }
                bool flag = FileHelper::createFile(_datafile);
                if(flag == false) {
                    DLOG("创建队列数据文件：%s失败了！", _datafile.c_str());
                    return false;
                }
                return true;
            }
            bool insert(MessagePtr& msg) {
                return insert(_datafile, msg);
            }
            void removeMsgFile() {
                FileHelper::removeFile(_datafile);
                FileHelper::removeFile(_tmpfile);
            }
            bool remove(MessagePtr& msg) {
                msg->mutable_payload()->set_valid("0"); // 这里的mutable是因为这样才可以更改想·
                std::string body = msg->payload().SerializeAsString();
                if(body.size() != msg->length()) {
                    DLOG("不能删除，因为新生成的数据和原来的不一样！");
                    return false;
                }
                FileHelper helper(_datafile);
                bool flag = helper.write(body.c_str(), msg->offset(), body.size());
                if(flag == false) {
                    DLOG("写入失败了！");
                    return false;
                }
                return true;
            }
            std::list<MessagePtr> gc() {
                bool flag = true;
                std::list<MessagePtr> ret;
                flag = load(ret);
                if(flag == false) {
                    DLOG("加载数据失败！");
                    return ret;
                }
                FileHelper::createFile(_tmpfile);
                for(auto& s : ret) {
                    DLOG("向临时文件中写入数据：%s", s->payload().body().c_str());
                    flag = insert(_tmpfile, s);
                    if(flag == false) {
                        DLOG("向临时文件中写入数据失败了!");
                        return ret;
                    }
                }
                flag = FileHelper::removeFile(_datafile);
                if(flag == false) {
                    DLOG("删除数据文件失败了!");
                    return ret;
                }
                flag = FileHelper(_tmpfile).rename(_datafile);
                if(flag == false) {
                    DLOG("重命名临时文件失败了!");
                    return ret;
                }
                return ret;
            }
        private:
            bool load(std::list<MessagePtr>& ret) {
                FileHelper data(_datafile);
                size_t offset = 0, msg_size;
                size_t fsize = data.size();
                bool flag;
                while(offset < fsize) {
                    flag = data.read((char*)&msg_size, offset, sizeof(size_t));
                    if(flag == false) {
                        DLOG("读取消息长度失败了!");
                        return false;
                    }
                    offset += sizeof(size_t);
                    std::string msg_body(msg_size, '\0');
                    flag = data.read(&msg_body[0], offset, msg_size);
                    if(flag == false) {
                        DLOG("读取消息数据失败！");
                        return false;
                    }
                    offset += msg_size;
                    MessagePtr msgp = std::make_shared<Message>();
                    msgp->mutable_payload()->ParseFromString(msg_body);
                    if(msgp->payload().valid() == "0") {
                        DLOG("加载到的无效消息：%s", msgp->payload().body().c_str());
                        continue;
                    }
                    ret.push_back(msgp);
                }
                return true;
            }
            bool insert(const std::string& filename, MessagePtr& msg) {
                std::string body = msg->payload().SerializeAsString();
                FileHelper helper(filename);
                size_t fsize = helper.size();
                size_t msg_size = body.size();
                bool flag = helper.write((char*)&msg_size, fsize, sizeof(size_t)); // 从文件的结尾开始写数据
                if(flag == false) {
                    DLOG("向队列数据文件写入数据的长度失败了！");
                    return false;
                }                
                flag = helper.write(body.c_str(), fsize + sizeof(size_t), body.size());
                if(flag == false) {
                    DLOG("向队列文件写入数据失败了！");
                    return false;
                }    
                msg->set_offset(fsize + sizeof(size_t));
                msg->set_length(body.size());
                return true;                             
            }   
        private:
            std::string _qname;
            std::string _datafile;
            std::string _tmpfile; 
    };
    class QueueMessage {
        public: 
            using ptr = std::shared_ptr<QueueMessage>;
            QueueMessage(std::string& dir, const std::string& qname) : _mapper(dir, qname), _valid_count(0), _total_count(0), _qname(qname){}
            bool recovery() {
                std::unique_lock<std::mutex> lock(_mutex);
                _msgs = _mapper.gc();
                for(auto& msg : _msgs) {
                    _durable_msgs.insert(std::make_pair(msg->payload().attribute().id(), msg));
                }
                _valid_count = _total_count = _msgs.size();
                return true;
            }
            bool insert(const BaicAttribute* ba, const std::string& body, bool queue_durable) {
                MessagePtr msg = std::make_shared<Message>();
                msg->mutable_payload()->set_body(body);
                if(ba != nullptr) {
                    DeliveryMode mode = queue_durable ? ba->delivery_mode() : DeliveryMode::UNDURABLE;
                    msg->mutable_payload()->mutable_attribute()->set_id(ba->id());
                    msg->mutable_payload()->mutable_attribute()->set_delivery_mode(mode);
                    msg->mutable_payload()->mutable_attribute()->set_routing_key(ba->routing_key());
                }else {
                    DeliveryMode mode = queue_durable ? DeliveryMode::DURABLE : DeliveryMode::UNDURABLE;
                    msg->mutable_payload()->mutable_attribute()->set_id(UUIDHelper::uuid());
                    msg->mutable_payload()->mutable_attribute()->set_delivery_mode(mode);
                    msg->mutable_payload()->mutable_attribute()->set_routing_key("");
                }
                std::unique_lock<std::mutex> lock(_mutex);
                if(msg->payload().attribute().delivery_mode() == DeliveryMode::DURABLE) {
                    msg->mutable_payload()->set_valid("1");
                    bool flag = _mapper.insert(msg);
                    if(flag == false) {
                        DLOG("持久化数据失败了！");
                        return false;
                    }
                    _valid_count++;
                    _total_count++;
                    _durable_msgs.insert(std::make_pair(msg->payload().attribute().id(), msg));
                }
                _msgs.push_back(msg);
                return true;
            }
            MessagePtr front() {
                std::unique_lock<std::mutex> lock(_mutex);
                if(_msgs.size() == 0) {
                    return MessagePtr();
                }
                auto it = _msgs.front();
                _msgs.pop_front();
                _waitack_msgs.insert(std::make_pair(it->payload().attribute().id(), it));
                return it;
            }
            bool remove(const std::string& msg_id) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _waitack_msgs.find(msg_id);
                if(it == _waitack_msgs.end()) {
                    DLOG("没有找到要删除的消息：id是%s。", msg_id.c_str());
                    return true;
                }
                if(it->second->payload().attribute().delivery_mode() == DeliveryMode::DURABLE) {
                    _durable_msgs.erase(msg_id);
                    _mapper.remove(it->second);
                    _valid_count--;
                    gc();
                }
                _waitack_msgs.erase(msg_id);
                return true;
            }
            size_t getable_count() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _msgs.size();
            }
            size_t total_count() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _total_count;
            }
            size_t durable_count() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _durable_msgs.size();
            }
            size_t waitack_count() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _waitack_msgs.size();
            }
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                _mapper.removeMsgFile();
                _msgs.clear();
                _durable_msgs.clear();
                _waitack_msgs.clear();
                _valid_count = 0;
                _total_count = 0;
            }
        private:
            bool GcCheck() {
                if(_total_count > 2000 && _valid_count * 10 / _total_count < 5) {
                    return true;
                }
                return false;
            }
            void gc() {
                // 判断一个是不是需要check函数
                if(GcCheck() == false) return;
                std::list<MessagePtr> msgs = _mapper.gc();
                for(auto& msg : msgs) {
                    auto it = _durable_msgs.find(msg->payload().attribute().id());
                    if(it == _durable_msgs.end()) {
                        DLOG("有一条持久化的消息没有进行内存的管理！");
                        _msgs.push_back(msg);
                        _durable_msgs.insert(std::make_pair(msg->payload().attribute().id(), msg));
                        continue;
                    }
                    it->second->set_offset(msg->offset());
                    it->second->set_length(msg->length());
                }
                _valid_count = _total_count = _msgs.size();
            }
        private:
            std::mutex _mutex;
            std::string _qname;
            size_t _valid_count;
            size_t _total_count;
            MessageMapper _mapper;
            std::list<MessagePtr> _msgs;
            std::unordered_map<std::string, MessagePtr> _durable_msgs;
            std::unordered_map<std::string, MessagePtr> _waitack_msgs;
    };
    class MessageManager {
        public:
            using ptr = std::shared_ptr<MessageManager>;
            MessageManager(const std::string& basedir):_basedir(basedir){}
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                for(auto& msg : _queue_msgs) {
                    msg.second->clear();
                }
            }
            void initQueueMessage(const std::string& qname) {
                QueueMessage::ptr q; // 这里之所以不给queueMessage是因为这个操作是IO操作比较耗时，加锁会更加降低代码的执行效率
                // 所以这里的和后面的都是因为如此
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it != _queue_msgs.end()) {
                        return;
                    }
                    q = std::make_shared<QueueMessage>(_basedir, qname);
                    _queue_msgs.insert(std::make_pair(qname, q));
                }
                q->recovery();
            }
            void destoryQueueMessage(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        return;
                    }
                    q = it->second;
                    _queue_msgs.erase(it);
                }
                q->clear();
            }
            bool insert(const std::string& qname, BaicAttribute* b, const std::string& body, bool isdurable) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("向队列插入：%s失败了！", qname.c_str());
                        return false;
                    }
                    q = it->second;
                }
                q->insert(b, body, isdurable);
                return true;
            }
            MessagePtr front(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("获取队列：%s首元素失败了！", qname.c_str());
                        return MessagePtr();
                    }
                    q = it->second;
                }
                return q->front();
            }
            void ack(const std::string& qname, const std::string& id) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("确认队列：%s的消息(id)：%s失败了！", qname.c_str(), id.c_str());
                        return;
                    }
                    q = it->second;
                }
                q->remove(id);
            }
            size_t getable_count(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("获取队列%s消息的待推送数量失败了！", qname.c_str());
                        return 0;
                    }
                    q = it->second;
                }
                return q->getable_count();
            }
            size_t total_count(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("获取队列%s持久化消息总数的数量失败了！", qname.c_str());
                        return 0;
                    }
                    q = it->second;
                }
                return q->total_count();
            }
            size_t durable_count(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("获取队列%s有效持久化消息送数量失败了！", qname.c_str());
                        return 0;
                    }
                    q = it->second;
                }
                return q->durable_count();
            }
            size_t waitack_count(const std::string& qname) {
                QueueMessage::ptr q;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _queue_msgs.find(qname);
                    if(it == _queue_msgs.end()) {
                        DLOG("获取队列%s待确定消息的数量失败了！", qname.c_str());
                        return 0;
                    }
                    q = it->second;
                }
                return q->waitack_count();
            }
        private:
            std::mutex _mutex;
            std::string _basedir;
            std::unordered_map<std::string, QueueMessage::ptr> _queue_msgs;

    };
}
#endif
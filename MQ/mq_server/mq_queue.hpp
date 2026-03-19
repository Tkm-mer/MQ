#ifndef __MY_MQ_QUEUE__
#define __MY_MQ_QUEUE__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <cstddef>
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <utility>

namespace mq {
    // 队列的结构体
    struct MsgQueue {
        using ptr = std::shared_ptr<MsgQueue>;
        std::string name;
        bool durable; // 是否持久化
        bool exclusive; // 是否独有
        bool auto_delete;
        google::protobuf::Map<std::string, std::string> args;
        MsgQueue() {}
        MsgQueue(const std::string& _name, bool _durable, bool _exclusive, bool _auto_delete, const google::protobuf::Map<std::string, std::string>& _args) 
            :name(_name), durable(_durable), exclusive(_exclusive), auto_delete(_auto_delete), args(_args){}
        void setArgs(const std::string& str) {
            std::vector<std::string> buffer;
            StrHelper::split(str, "&", buffer);
            for(auto& s : buffer) {
                size_t pos = s.find("=");
                std::string key = s.substr(0, pos);
                std::string val = s.substr(pos + 1);
                args[key] = val;
            }
        }
        std::string getArgs() {
            std::string ret = "";
            for(auto& s : args) {
                ret += s.first + "=" + s.second + "&";
            }
            return ret;
        }
    };
    using QueueMap = std::unordered_map<std::string, MsgQueue::ptr>; // 一个名字对应一个队列的结构体指针
    // 队列的持久化存储，也就是和数据库相关联的结构了。
    class MsgQueueMapper {
        public:
            MsgQueueMapper(const std::string& dbfile) : _sql_helper(dbfile) {
                std::string path = FileHelper::findParentDirectory(dbfile);
                FileHelper::createDirectory(path);
                _sql_helper.open();
                createTable();
            }
            void createTable() {
                std::stringstream ss;
                ss << "create table if not exists queue_table(";
                ss << "name varchar(32) primary key, ";
                ss << "durable int, ";
                ss << "exclusive int, ";
                ss << "auto_delete int, ";
                ss << "args varchar(256));";
                assert(_sql_helper.exec(ss.str(), nullptr, nullptr));
            }
            void removeTable() {
                std::string sql = "drop table if exists queue_table;";
                _sql_helper.exec(sql, nullptr, nullptr);
            }
            bool insert(MsgQueue::ptr& p) {
                std::stringstream ss;
                ss << "insert into queue_table values(";
                ss << "'" << p->name << "', ";
                ss << p->durable << ", ";
                ss << p->exclusive << ", ";
                ss << p->auto_delete << ", ";
                ss << "'" << p->getArgs() << "');";
                return _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            void remove(const std::string& _name) {
                std::stringstream ss;
                ss << "delete from queue_table where name=";
                ss << "'" << _name << "';";
                _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            QueueMap recovery() {
                QueueMap ret;
                std::string sql = "select name, durable, exclusive, auto_delete, args from queue_table;";
                _sql_helper.exec(sql, selectCallBack, &ret);
                return ret;
            }
        private:
            static int selectCallBack(void *data, int numcol, char** argv, char** colNames) {
                QueueMap *ret = (QueueMap*)data;
                MsgQueue::ptr ms = std::make_shared<MsgQueue>();
                ms->name = argv[0];
                ms->durable = (bool)std::stoi(argv[1]);
                ms->exclusive = (bool)std::stoi(argv[2]);
                ms->auto_delete = (bool)std::stoi(argv[3]);
                if(argv[4]) ms->setArgs(argv[4]);
                ret->insert(std::make_pair(ms->name, ms));
                return 0;
            }
        private:
            SqliteHelper _sql_helper;
    };
    class MsgQueueManger {
        public:
            using ptr = std::shared_ptr<MsgQueueManger>;
            MsgQueueManger(const std::string& dbfile) : _mapper(dbfile) {
                _msg_queues = _mapper.recovery();
            }

            bool declareQueue(const std::string& _name, bool _durable, bool _exclusive, bool _auto_delete,
            const google::protobuf::Map<std::string, std::string>& _args){
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _msg_queues.find(_name);
                if(it != _msg_queues.end()) {
                    return true;    
                }
                MsgQueue::ptr ms = std::make_shared<MsgQueue>();
                ms->name = _name;
                ms->durable = _durable;
                ms->exclusive = _exclusive;
                ms->auto_delete = _auto_delete;
                ms->args = _args;
                if(_durable == true) {
                    bool ret = _mapper.insert(ms);
                    if(ret == false) return false;
                }
                _msg_queues.insert(std::make_pair(_name, ms));
                return true;
            }
            void deleteQueue(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _msg_queues.find(_name);
                if(it == _msg_queues.end()) {
                    return;
                }
                if(it->second->durable == true) {
                    _mapper.remove(_name);
                }
                _msg_queues.erase(_name);
            }
            MsgQueue::ptr selectQueue(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _msg_queues.find(_name);
                if(it == _msg_queues.end()) {
                    return MsgQueue::ptr();
                }
                return it->second;
            }
            QueueMap allQueues() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _msg_queues;
            }
            bool exists(const std::string& _name) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _msg_queues.find(_name);
                if(it == _msg_queues.end()) return false;
                else return true;
            }
            size_t size() {
                std::unique_lock<std::mutex> lock(_mutex);
                return _msg_queues.size();
            }
            void clear() {
                _mapper.removeTable();
                _msg_queues.clear();
            }
        private:
            std::mutex _mutex;
            MsgQueueMapper _mapper;
            QueueMap _msg_queues;
    };
}
#endif
#ifndef __MY_BINDING_H__
#define __MY_BINDING_H__
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>

namespace mq {
    struct Binding {
        using ptr = std::shared_ptr<Binding>;
        std::string exchange_name;
        std::string queue_name;
        std::string binding_key;
        Binding(){}
        Binding(const std::string& _exchange_name, const std::string& _queue_name, const std::string& _binding_key):
        exchange_name(_exchange_name), queue_name(_queue_name), binding_key(_binding_key){}
    };
    using MsgQueueBindingMap = std::unordered_map<std::string, Binding::ptr>;
    using BindingMap = std::unordered_map<std::string, MsgQueueBindingMap>; // 这样做是为了方便后续的操作
    class BindingMapper {
        public: 
            BindingMapper(const std::string& dbfile): _sql_helper(dbfile){
                const std::string path = FileHelper::findParentDirectory(dbfile);
                FileHelper::createDirectory(path);
                _sql_helper.open();
                createTable();
            }
            void createTable() {
                std::stringstream ss;
                ss << "create table if not exists binding_table(";
                ss << "exchange_name varchar(128), ";
                ss << "queue_name varchar(128), ";
                ss << "binding_key varchar(128));";
                assert(_sql_helper.exec(ss.str(), nullptr, nullptr));
            }
            void removeTable() {
                std::string sql = "drop table if exists binding_table;";
                _sql_helper.exec(sql, nullptr, nullptr);
            }
            bool insert(Binding::ptr& p) {
                std::stringstream ss;
                ss << "insert into binding_table values(";
                ss << "'" << p->exchange_name << "', ";
                ss << "'" << p->queue_name << "', ";
                ss << "'" << p->binding_key << "' );";
                return _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            void remove(const std::string& ename, const std::string& qname) {
                std::stringstream ss;
                ss << "delete from binding_table where ";
                ss << "exchange_name='" << ename << "' and ";
                ss << "queue_name='" << qname << "';";
                _sql_helper.exec(ss.str(), nullptr, nullptr); 
            }
            void removeExchangeBinding(const std::string& ename) {
                std::stringstream ss;
                ss << "delete from binding_table where ";
                ss << "exchange_name='" << ename << "';";
                _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            void removeQueueBinding(const std::string& qname) {
                std::stringstream ss;
                ss << "delete from binding_table where ";
                ss << "queue_name='" << qname << "';";
                _sql_helper.exec(ss.str(), nullptr, nullptr);
            }
            BindingMap recovery() {
                BindingMap ret;
                std::string sql = "select exchange_name, queue_name, binding_key from binding_table;";
                _sql_helper.exec(sql, selectCallBack, &ret);
                return ret;
            }
        private:
            static int selectCallBack(void *data, int numcol, char** argv, char** colNames) {
                BindingMap* ret = (BindingMap*) data;
                // 这里我们就不能使用之前的逻辑写了,因为这里的hash表和之前我们使用的是用很大的区别的，如果我们像之前那样
                // 添加结果的话，会把我们的交换机为key的hash表删除掉的，所以这里我们要先获取到以交换机为key的hash表才行
                Binding::ptr bp = std::make_shared<Binding>(argv[0], argv[1], argv[2]);
                MsgQueueBindingMap &mqbm = (*ret)[bp->exchange_name]; // 这里必须使用引用，当exchange_name不存在的时候，这个[]就可以创建一个key为exchange_name
                // value为空的默认值, 引用的改变是一起改的
                mqbm.insert(std::make_pair(bp->queue_name, bp));
                return 0;
            }
        private:
            SqliteHelper _sql_helper;
    };
    class BindingManager {
        public:
            using ptr = std::shared_ptr<BindingManager>;
            BindingManager(const std::string& dbfile):_mapper(dbfile){
                _bindings = _mapper.recovery();
            }
            bool bind(const std::string& ename, const std::string& qname, const std::string& key, bool durable) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _bindings.find(ename);
                if(it != _bindings.end() && it->second.find(qname) != it->second.end()) {
                    return true;
                }
                Binding::ptr b = std::make_shared<Binding>(ename, qname, key);
                if(durable == true) {
                    bool f = _mapper.insert(b);
                    if(f == false) {
                        return false;   
                    }
                }
                auto& q = _bindings[ename];
                q.insert(std::make_pair(qname, b));
                return true;
            }
            void unBind(const std::string& ename, const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _bindings.find(ename);
                if(it == _bindings.end()) return;
                auto at = it->second.find(qname);
                if(at == it->second.end()) return;
                _mapper.remove(ename, qname);
                _bindings[ename].erase(qname);
            }
            void remveExchangeBindings(const std::string& ename) {
                std::unique_lock<std::mutex> lock(_mutex);
                _mapper.removeExchangeBinding(ename);
                _bindings.erase(ename);
            }
            void removeMsgQueueBindings(const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                _mapper.removeQueueBinding(qname);
                for(auto it = _bindings.begin(); it != _bindings.end(); it++) {
                    it->second.erase(qname);
                }
            }
            MsgQueueBindingMap getExchangeBindings(const std::string& ename) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _bindings.find(ename);
                if(it == _bindings.end()) {
                    return MsgQueueBindingMap();
                }
                return it->second;
            }
            Binding::ptr getBinding(const std::string& ename, const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it1 = _bindings.find(ename);
                if(it1 == _bindings.end()) {
                    return Binding::ptr();
                }
                auto it2 = it1->second.find(qname);
                if(it2 == it1->second.end()) {
                    return Binding::ptr();
                }
                return it2->second;
            }
            bool exists(const std::string& ename, const std::string& qname) {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it1 = _bindings.find(ename);
                if(it1 == _bindings.end()) {
                    return false;
                }
                auto it2 = it1->second.find(qname);
                if(it2 == it1->second.end()) {
                    return false;
                }
                return true;
            }
            size_t size() {
                std::unique_lock<std::mutex> lock(_mutex);
                size_t ret = 0;
                for(auto it = _bindings.begin(); it != _bindings.end(); it++) {
                    ret += it->second.size();
                }
                return ret;
            }
            void clear() {
                std::unique_lock<std::mutex> lock(_mutex);
                _mapper.removeTable();
                _bindings.clear();
            }
        private:
            std::mutex _mutex;
            BindingMap _bindings;
            BindingMapper _mapper;
    };
}
#endif
#ifndef __M_HELPER_H__
#define __M_HELPER_H__
#include <iostream>
#include <assert.h>
#include <sqlite3.h>
#include <string>
#include <vector>
#include <random>
#include <sstream>
#include <iomanip>
#include <atomic>
#include <sys/stat.h>
#include <fstream>
#include <cerrno>
#include <cstring>

#include "mq_logger.hpp"

namespace mq
{
    class SqliteHelper
    {
    public:
        typedef int (*SqliteCallback)(void *, int, char **, char **);
        SqliteHelper(const std::string &dbfile) : _dbfile(dbfile) {}

        bool open(int level = SQLITE_OPEN_FULLMUTEX)
        {
            int ret = sqlite3_open_v2(_dbfile.c_str(), &_handler, level | SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE, nullptr);
            if (ret != SQLITE_OK)
            {
                ELOG("打开或是创建数据库文件失败：%s", sqlite3_errmsg(_handler));
                return false;
            }
            return true;
        }

        bool exec(const std::string &sql, SqliteCallback cb, void *arg)
        {
            int ret = sqlite3_exec(_handler, sql.c_str(), cb, arg, nullptr);
            if (ret != SQLITE_OK)
            {
                ELOG("%s \n语句执行失败了；%s", sql.c_str(), sqlite3_errmsg(_handler));
                return false;
            }
            return true;
        }

        void close()
        {
            if (_handler)
            {
                sqlite3_close_v2(_handler);
            }
        }

    private:
        std::string _dbfile;
        sqlite3 *_handler;
    };
    class StrHelper
    {
    public:
        static size_t split(const std::string &str, const std::string &sep, std::vector<std::string> &ret)
        {
            size_t pos = 0, index = 0;
            int str_len = str.size();
            int sep_len = sep.size();
            while (index < str_len)
            {
                pos = str.find(sep, index);
                if (pos == std::string::npos)
                {
                    ret.push_back(str.substr(index));
                    return ret.size();
                }
                if (pos == index)
                {
                    index = pos + sep_len;
                    continue;
                }
                ret.push_back(str.substr(index, pos - index));
                index = pos + sep_len;
            }
            return ret.size();
        }
    };
    class UUIDHelper // 统一码
    {
    public:
        static std::string uuid()
        {
            std::random_device rd;
            std::mt19937_64 ger(rd());
            std::uniform_int_distribution<int> dis(0, 255);
            std::stringstream ss;
            for (int i = 0; i < 8; i++)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << dis(ger);
                if (i == 3 || i == 5 || i == 7)
                {
                    ss << "-";
                }
            }
            static std::atomic<size_t> seq(1);
            size_t num = seq.fetch_add(1);
            for (int i = 7; i >= 0; i--)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << ((num >> (i * 8)) & 0xff);
                if (i == 6)
                {
                    ss << "-";
                }
            }
            return ss.str();
        }
    };
    class FileHelper {
        public:
            FileHelper(const std::string& filename):_filename(filename){}
            // 判断存在
            bool exist() {
                struct stat st;
                return (stat(_filename.c_str(), &st) == 0);
            }
            // 文件的大小
            size_t size() {
                struct stat st;
                int f = stat(_filename.c_str(), &st); //判断文件是否存在
                if(f < 0) {
                    return 0;
                }
                return st.st_size;
            }
            // 读文件(指定位置了)
            bool read(char* buffer, size_t offset, size_t len) {
                std::ifstream ifs(_filename, std::ios::binary | std::ios::in);
                if(ifs.is_open() == false) {
                    ELOG("%s 文件打开失败了！", _filename.c_str());
                    return false;
                }
                ifs.seekg(offset, std::ios::beg);
                ifs.read(buffer, len);
                if(ifs.good() == false) // 检查文件流的状态是否良好
                {
                    ELOG("%s 文件读取数据失败了！", _filename.c_str());
                    ifs.close();
                    return false;
                }
                ifs.close();
                return true;
            }
            // 读文件(没有指定位置)复用了上面的代码
            bool read(std::string& buffer) {
                size_t size = this->size();
                buffer.resize(size);
                return this->read(&buffer[0], 0, size);// 这个this可以不用写
            }
            // 写文件(指定位置写)
            bool write(const char* buffer, size_t offset, size_t len) {
                // 这里如果只有out会清空原来的文件的，in和out一起实现了读写的操作
                std::fstream fs(_filename, std::ios::binary | std::ios::out | std::ios::in); 
                if(fs.is_open() == false) {
                    ELOG("%s 文件打开失败了!", _filename.c_str());
                    return false;
                }
                fs.seekg(offset, std::ios::beg);
                fs.write(buffer, len);
                if(fs.is_open() == false) {
                    ELOG("%s 文件写入失败了!", _filename.c_str());
                    fs.close();
                    return false;
                }
                fs.close();
                return true;
            }
            // 写文件(没有指定位置的)
            bool write(const std::string& buffer) {
                return write(buffer.c_str(), 0, buffer.size());
            }
            // 重命名文件
            bool rename(const std::string& newname) {
                return (::rename(_filename.c_str(), newname.c_str()) == 0);
            }
            // 父目录
            static std::string findParentDirectory(const std::string& filename) {
                size_t pos = filename.rfind("/");
                if(pos == std::string::npos) {
                    return "./";
                }
                std::string path = filename.substr(0, pos);
                return path;
            }
            // 文件的创建
            static bool createFile(const std::string& filename) {
                std::fstream ofs(filename, std::ios::binary | std::ios::out);
                if(ofs.is_open() == false) {
                    ELOG("%s 文件打开失败了！", filename.c_str());
                    return false;
                }
                ofs.close();
                return true;
            }
            // 删除文件
            static bool removeFile(const std::string& filename) {
                return (::remove(filename.c_str()) == 0);
            }
            // 创建目录
            static bool createDirectory(const std::string& path) {
                size_t pos = 0, index = 0, n = path.size();
                while(index < n) {
                    pos = path.find("/", index);
                    if(pos == std::string::npos) {
                        return (mkdir(path.c_str(), 0775) == 0);
                    }
                    std::string temppath = path.substr(0, pos);
                    int flag = mkdir(temppath.c_str(), 0775);
                    if(flag != 0 && errno != EEXIST) {
                        ELOG("创建%s失败: %s", temppath.c_str(), strerror(errno));
                        return false;
                    }
                    index = pos + 1;
                }
                return true;
            }
            // 删除目录
            static bool removeDirectory(const std::string& path) {
                std::string cmd = "rm -rf " + path;
                return (system(cmd.c_str()) != -1); 
            }
        private:
            std::string _filename;
    };
}
#endif

# MQ项目构建指南

## 构建环境要求
- CMake 3.10+
- GCC/Clang (支持C++11)
- Protobuf
- SQLite3
- Muduo网络库

## 构建步骤

### 1. 准备依赖
确保已安装以下依赖：
```bash
# Ubuntu/Debian
sudo apt-get install cmake protobuf-compiler libprotobuf-dev libsqlite3-dev

# CentOS/RHEL
sudo yum install cmake protobuf protobuf-devel sqlite-devel
```

### 2. 构建项目
```bash
# 创建构建目录
mkdir build
cd build

# 配置项目
cmake ..

# 编译
make -j$(nproc)
```

### 3. 运行
```bash
# 启动服务端
./bin/mqserver

# 运行生产者
./bin/publish_client

# 运行消费者
./bin/consume_client
```

## 项目结构
```
MQ/
├── CMakeLists.txt          # 主构建文件
├── mq_server/              # 服务端代码
├── mq_client/              # 客户端代码
├── mqcommon/               # 公共代码
├── mqtest/                 # 测试代码
├── third/                  # 第三方库
└── docs/                   # 文档
```

## 已修复的问题
1. ✅ 修复路由键合法性判断逻辑错误
2. ✅ 移除硬编码绝对路径
3. ✅ 创建统一CMakeLists.txt
4. ✅ 优化依赖管理

## 下一步计划
- 实现发布确认机制
- 添加消息重投递功能
- 实现死信队列
- 优化存储层性能

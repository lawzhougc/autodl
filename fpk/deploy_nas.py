#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
4kautodl - 自动化 NAS 部署与 FPK 生成工具
1. 自动执行 build_fpk.py 打包生成最新 FPK 安装包
2. 上传安装包至飞牛 NAS (172.21.137.219) 并热更新部署
3. 更新飞牛数据库版本号与重启服务，验证健康状态
4. 注意：依据交付规范，部署后严禁自动推送到 GitHub，必须等待用户测试指令！
"""

import os
import sys
import socket
import subprocess
import re
import paramiko

sys.stdout.reconfigure(encoding='utf-8')

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
FPK_DIR = os.path.join(ROOT, "fpk", "autodl")
BUILD_SCRIPT = os.path.join(ROOT, "fpk", "build_fpk.py")

NAS_CANDIDATE_HOSTS = ["172.21.136.52", "172.21.137.219"]
NAS_PORT = int(os.environ.get("NAS_PORT", "22"))
NAS_USER = os.environ.get("NAS_USER", "lawzhou")
NAS_PASS = os.environ.get("NAS_PASS", "zgc@3slw.com")


def resolve_nas_host():
    env_host = os.environ.get("NAS_HOST", "").strip()
    if env_host:
        return env_host
    for h in NAS_CANDIDATE_HOSTS:
        try:
            with socket.create_connection((h, NAS_PORT), timeout=3):
                return h
        except Exception:
            continue
    return NAS_CANDIDATE_HOSTS[0]


NAS_HOST = resolve_nas_host()


def get_version():
    manifest_path = os.path.join(FPK_DIR, "manifest")
    with open(manifest_path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            m = re.match(r'^\s*version\s*=\s*["\']?([^"\'\s]+)', line)
            if m:
                return m.group(1)
    return "0.2.21"


def run_build():
    print("==> [阶段 1/4] 执行 FPK 自动构建与文件同步...")
    res = subprocess.run([sys.executable, BUILD_SCRIPT], cwd=ROOT)
    if res.returncode != 0:
        raise RuntimeError("FPK 构建失败，中止部署！")


def get_ssh():
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(NAS_HOST, port=NAS_PORT, username=NAS_USER, password=NAS_PASS, timeout=20)
    return ssh


def run_cmd(ssh, cmd):
    full_cmd = f"echo '{NAS_PASS}' | sudo -S {cmd}"
    stdin, stdout, stderr = ssh.exec_command(full_cmd)
    out = stdout.read().decode('utf-8', 'ignore')
    err = stderr.read().decode('utf-8', 'ignore')
    return out, err


def deploy():
    ver = get_version()
    print(f"\n========================================================")
    print(f"🚀 开始部署 4kautodl v{ver} 至 NAS ({NAS_HOST})")
    print(f"========================================================")

    # 1. 构建
    run_build()

    local_fpk = os.path.join(ROOT, f"autodl-{ver}.fpk")
    generic_fpk = os.path.join(ROOT, "autodl.fpk")
    remote_fpk = f"/tmp/autodl-{ver}.fpk"

    if not os.path.exists(local_fpk):
        raise FileNotFoundError(f"未找到生成的安装包: {local_fpk}")

    # 2. SSH 连接与上传
    print(f"\n==> [阶段 2/4] 连接 NAS 并上传安装包...")
    ssh = get_ssh()
    print("      已成功建立 SSH 连接!")

    sftp = ssh.open_sftp()
    print(f"      上传: {local_fpk} -> {remote_fpk}")
    sftp.put(local_fpk, remote_fpk)
    if os.path.exists(generic_fpk):
        sftp.put(generic_fpk, "/tmp/autodl.fpk")
    sftp.close()
    print("      安装包上传成功!")

    # 3. 远端热替换与数据库更新
    print(f"\n==> [阶段 3/4] 远端服务停止、配置备份与代码热替换...")
    run_cmd(ssh, "rm -rf /tmp/fpk_extract && mkdir -p /tmp/fpk_extract")
    run_cmd(ssh, f"tar -xzf {remote_fpk} -C /tmp/fpk_extract")

    print("      停止旧版本 autodl 服务...")
    out, _ = run_cmd(ssh, "/usr/local/bin/appcenter-cli stop autodl")
    if out.strip():
        print("      " + out.strip().split("\n")[-1])

    print("      备份用户运行时配置...")
    run_cmd(ssh, f"cp -p /usr/local/apps/@appdata/autodl/config.json /usr/local/apps/@appdata/autodl/config.json.bak.{ver} 2>/dev/null || true")

    print("      覆盖新版本代码与静态资源...")
    run_cmd(ssh, "tar -xzf /tmp/fpk_extract/app.tgz -C /usr/local/apps/@appcenter/autodl/")
    run_cmd(ssh, "if [ -d /var/apps/autodl/cmd ]; then cp -rf /tmp/fpk_extract/cmd/* /var/apps/autodl/cmd/ && chmod +x /var/apps/autodl/cmd/*; fi 2>/dev/null || true")
    run_cmd(ssh, "chmod +x /usr/local/apps/@appcenter/autodl/server/gy_autodl.py /usr/local/apps/@appcenter/autodl/server/web/app.py /usr/local/apps/@appcenter/autodl/server/bin/depcheck 2>/dev/null || true")

    print(f"      更新飞牛应用数据库版本记录为 v{ver}...")
    run_cmd(ssh, f'sudo -u postgres psql -d appcenter -c "UPDATE app SET version=\'{ver}\' WHERE app_name=\'autodl\';"')

    print("      启动新版本 4kautodl 服务...")
    out, _ = run_cmd(ssh, "/usr/local/bin/appcenter-cli start autodl")
    if out.strip():
        print("      " + out.strip().split("\n")[-1])

    # 4. 验证状态
    print(f"\n==> [阶段 4/4] 验证部署与健康状态...")
    stat_out, _ = run_cmd(ssh, "/usr/local/bin/appcenter-cli status autodl")
    list_out, _ = run_cmd(ssh, "/usr/local/bin/appcenter-cli list | grep autodl")
    ps_out, _ = run_cmd(ssh, "ps aux | grep autodl | grep -v grep")
    curl_out, _ = run_cmd(ssh, "curl -s -m 5 http://127.0.0.1:8770/api/status | head -c 200 || true")

    print(f"      状态: {stat_out.strip()}")
    print(f"      应用中心列表: {list_out.strip()}")
    print(f"      后台进程: {ps_out.strip()}")
    print(f"      Web 响应: {curl_out.strip()[:100]}...")

    # 清理远端临时目录
    run_cmd(ssh, "rm -rf /tmp/fpk_extract")
    ssh.close()

    print(f"\n========================================================")
    print(f"🎉 4kautodl v{ver} 已成功构建并部署到 NAS ({NAS_HOST})!")
    print(f"⚠️  提醒：请先在本地浏览器测试验证，确认无误后再执行 git push 推送 GitHub！")
    print(f"========================================================")


if __name__ == '__main__':
    deploy()

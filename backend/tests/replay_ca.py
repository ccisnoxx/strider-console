"""核对重放镜像的 OpenSSL 默认目录能否独立提供完整的系统根证书。"""

import os
import re
import ssl
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory


def verify_ca_directory(bundle: Path, directory: Path) -> int:
    # 用 OpenSSL 重建参照索引。多个证书可有相同的主题名，必须保留所有连续编号。
    roots = re.findall(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", bundle.read_text(), re.S)
    if not roots:
        raise ValueError("重放镜像的系统 CA 包为空")
    with TemporaryDirectory() as tmp:
        expected = Path(tmp)
        for index, pem in enumerate(roots):
            (expected / f"{index}.pem").write_text(pem + "\n")
        subprocess.run(["openssl", "rehash", tmp], check=True)
        groups = defaultdict(list)
        for path in expected.iterdir():
            if path.is_symlink():
                groups[path.stem].append(path.name)
        if sum(map(len, groups.values())) != len(roots):
            raise ValueError("重放镜像的系统 CA 索引不完整")
        for stem, names in groups.items():
            needed = {ssl.PEM_cert_to_DER_cert((expected / name).read_text()) for name in names}
            installed = {ssl.PEM_cert_to_DER_cert((directory / name).read_text()) for name in names}
            if installed != needed:
                raise ValueError(f"重放镜像的系统 CA 目录与证书包不一致 {stem}")
    return len(roots)


def context_ms():
    started = time.process_time()
    for _ in range(8):
        ssl.create_default_context()
    return round((time.process_time() - started) * 1000 / 8, 3)


if __name__ == "__main__":
    paths = ssl.get_default_verify_paths()
    count = verify_ca_directory(Path(paths.cafile), Path(paths.capath))
    before = context_ms()
    os.environ["SSL_CERT_FILE"] = ""
    lazy = ssl.get_default_verify_paths()
    context = ssl.create_default_context()
    if (lazy.cafile is not None or lazy.capath != paths.capath
            or context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname):
        raise RuntimeError("重放镜像的默认 TLS 校验设置不符")
    print("REPLAY_CA", count, lazy.capath, "context_ms", before, context_ms())

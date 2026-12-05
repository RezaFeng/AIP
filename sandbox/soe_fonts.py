# -*- coding: utf-8 -*-
"""在无网络代码沙箱中为中国公文常用字体提供统一路径查找与 ReportLab 注册。"""

from pathlib import Path

SOE_FONT_FILES: dict[str, Path] = {
    "SimSun": Path("/usr/share/fonts/soe/SimSun.ttf"),
    "宋体": Path("/usr/share/fonts/soe/SimSun.ttf"),
    "SongTi": Path("/usr/share/fonts/soe/SimSun.ttf"),
    "FZXiaoBiaoSong": Path("/usr/share/fonts/soe/SimSun.ttf"),
    "FangSong": Path("/usr/share/fonts/soe/FangSong.ttf"),
    "仿宋": Path("/usr/share/fonts/soe/FangSong.ttf"),
    "FangSong_GB2312": Path("/usr/share/fonts/soe/FangSong.ttf"),
    "KaiTi": Path("/usr/share/fonts/soe/KaiTi.ttf"),
    "楷体": Path("/usr/share/fonts/soe/KaiTi.ttf"),
    "KaiTi_GB2312": Path("/usr/share/fonts/soe/KaiTi.ttf"),
    "WenKai": Path("/usr/share/fonts/soe/WenKai.ttf"),
    "霞鹜文楷": Path("/usr/share/fonts/soe/WenKai.ttf"),
    "WenKai-Bold": Path("/usr/share/fonts/soe/WenKai-Bold.ttf"),
    "SimHei": Path("/usr/share/fonts/soe/SimHei.ttf"),
    "黑体": Path("/usr/share/fonts/soe/SimHei.ttf"),
    "MicrosoftYaHei": Path("/usr/share/fonts/soe/SimHei.ttf"),
    "YaHei": Path("/usr/share/fonts/soe/SimHei.ttf"),
    "TimesNewRoman": Path("/usr/share/fonts/soe/TimesNewRoman.ttf"),
    "Arial": Path("/usr/share/fonts/soe/Arial.ttf"),
}


def font_path(name: str = "FangSong") -> str:
    """按字体名或中文别名返回可用 TTF 文件路径，供 Pillow 等库直接使用。"""
    candidate = SOE_FONT_FILES.get(name)
    if candidate is not None and candidate.exists():
        return str(candidate)
    for fallback in SOE_FONT_FILES.values():
        if fallback.exists():
            return str(fallback)
    raise FileNotFoundError(f"未找到可用公文字体: {name}")


def register_reportlab_fonts() -> list[str]:
    """向 ReportLab 注册容器内全部公文 TTF 字体并返回已注册字体名列表。"""
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont

    registered: list[str] = []
    for name, path in SOE_FONT_FILES.items():
        if not path.exists():
            continue
        if name not in pdfmetrics.getRegisteredFontNames():
            pdfmetrics.registerFont(TTFont(name, str(path)))
        registered.append(name)
    return registered

"""旧版 analyzer 兼容表。迁移 e24a9b6d81cf 依赖此快照，不随前端下拉词表扩充。

只识别完整型号，不从自由文本推断，也不根据型号猜测实际离子源。
"""

_MODEL_ANALYZERS = {
    "Orbitrap": (
        "Orbitrap Exploris 480",
        "Orbitrap Exploris 240",
        "Orbitrap Exploris 120",
        "Q Exactive HF",
        "Q Exactive",
        "LTQ Orbitrap XL",
    ),
    "Q-TOF": (
        "timsTOF fleX",
        "timsTOF fleX MALDI-2",
        "Cyclic IMS P20",
        "SYNAPT XS",
        "SYNAPT G2-Si",
        "iMScope QT",
        "iMScope QT (LCMS-9030)",
        "iMScope QT (LCMS-9050)",
    ),
    "Q-MRT": ("Xevo MRT", "Xevo MRT P10", "SELECT SERIES MRT"),
    "TOF": ("rapifleX",),
    "TOF/TOF": ("neofleX", "MALDI-7090", "rapifleX TOF/TOF"),
    "FTICR": ("scimaX", "timsMRMS", "solariX"),
    "IT-TOF": ("iMScope TRIO",),
}
LEGACY_INSTRUMENTS = {
    model.lower(): (model, analyzer) for analyzer, models in _MODEL_ANALYZERS.items() for model in models
}


def legacy_instrument(value: str | None) -> tuple[str, str] | None:
    return LEGACY_INSTRUMENTS.get((value or "").strip().lower())


def split_analyzers(values: list[str]) -> tuple[list[str], list[str]]:
    """集合可能同时含型号和类型，按首次出现顺序去重。"""
    models, analyzers = [], []
    for value in values:
        match = legacy_instrument(value)
        if match:
            models.append(match[0])
            analyzers.append(match[1])
        else:
            analyzers.append(value)
    return list(dict.fromkeys(models)), list(dict.fromkeys(analyzers))

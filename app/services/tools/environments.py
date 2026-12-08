from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import ToolEnvironmentFailure, ToolEnvironmentState
from app.core.settings import ScriptSandboxSettings
from app.models.tool import UserToolVersion
from app.services.tools.resources import SandboxConfigurationError, clear_verified_image_cache
from app.services.tools.script_sandbox import ScriptEnvironment

ENVIRONMENT_FIELDS = (
    "environment_state",
    "environment_spec_hash",
    "environment_key",
    "environment_image",
    "environment_lock",
    "environment_manifest",
    "environment_error_code",
    "environment_error_detail",
)

FAILURE_MESSAGES = {
    ToolEnvironmentFailure.IMAGE_UNAVAILABLE: "基础镜像不可用，请联系维护者准备沙箱镜像后重试",
    ToolEnvironmentFailure.DEPENDENCIES_UNAVAILABLE: "预构建沙箱镜像缺少所需依赖，请联系维护者更新基础镜像",
    ToolEnvironmentFailure.DEPENDENCY_NETWORK_ERROR: "依赖准备网络连接失败，请稍后重试",
    ToolEnvironmentFailure.INSTALL_FAILED: "依赖环境不可用，请联系维护者检查基础镜像",
    ToolEnvironmentFailure.BUILD_TIMEOUT: "依赖环境准备超时，请稍后重试",
    ToolEnvironmentFailure.SIZE_LIMIT: "依赖环境超过文件数量或容量限制",
    ToolEnvironmentFailure.INVALID_ARTIFACT: "依赖环境校验失败，请重新试运行",
    ToolEnvironmentFailure.WORKER_INTERRUPTED: "环境准备任务被中断，请重试",
    ToolEnvironmentFailure.CONFIGURATION_ERROR: "沙箱镜像配置不可用，请联系维护者",
}


class EnvironmentBuildError(ValueError):
    def __init__(self, code: ToolEnvironmentFailure, detail: str | None = None) -> None:
        super().__init__(FAILURE_MESSAGES[code])
        self.code = code
        self.detail = detail


def initial_environment_fields(requirements: list[str], previous: UserToolVersion | None = None) -> dict:
    fields = {key: None for key in ENVIRONMENT_FIELDS}
    fields["environment_state"] = ToolEnvironmentState.READY if requirements else ToolEnvironmentState.NOT_REQUIRED
    if requirements:
        fields["environment_lock"] = list(requirements)
    if (
        previous is not None
        and previous.requirements == requirements
        and previous.environment_state in (ToolEnvironmentState.READY, ToolEnvironmentState.NOT_REQUIRED)
        and previous.environment_image is not None
    ):
        fields.update({key: getattr(previous, key) for key in ENVIRONMENT_FIELDS})
    return fields


def environment_output(version: UserToolVersion) -> dict:
    message = FAILURE_MESSAGES.get(version.environment_error_code)
    if version.script_language is not None and version.environment_image is None:
        message = (
            "历史版本未固定镜像，请创建并试运行新版本；不会补写旧版历史环境"
            if version.verified
            else "尚未固定运行镜像；首次显式试运行将固定当前版本的镜像，正式调用不会自动绑定"
        )
    if message and version.environment_error_detail:
        message += f"（{version.environment_error_detail}）"
    return {
        "state": version.environment_state,
        "image": version.environment_image,
        "failure_code": version.environment_error_code,
        "message": message,
        "locked_requirements": version.environment_lock or [],
    }


def clear_environment_verify_cache() -> None:
    clear_verified_image_cache()


async def pin_script_image(
    db: AsyncSession,
    version: UserToolVersion,
    *,
    settings: ScriptSandboxSettings | None = None,
) -> str:
    active = settings or ScriptSandboxSettings()
    if version.environment_image is not None:
        return version.environment_image
    if version.verified:
        raise SandboxConfigurationError("历史版本未固定沙箱镜像，请创建并试运行新版本")
    image = (active.image or "").strip()
    if not image:
        raise SandboxConfigurationError("未配置可用的脚本沙箱镜像")
    version.environment_image = image
    if version.requirements:
        version.environment_state = ToolEnvironmentState.READY
        version.environment_lock = list(version.requirements)
        version.environment_error_code = None
        version.environment_error_detail = None
    await db.commit()
    return image


async def require_script_environment(
    version: UserToolVersion,
    *,
    settings: ScriptSandboxSettings | None = None,
) -> ScriptEnvironment:
    if version.environment_state == ToolEnvironmentState.FAILED:
        raise SandboxConfigurationError("脚本依赖环境状态异常，请重试或重新试运行")
    if not version.environment_image:
        raise SandboxConfigurationError("脚本运行镜像尚未固定，请先显式试运行当前版本")
    return ScriptEnvironment(image=version.environment_image, site=None)

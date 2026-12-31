"""Pinned V3 workflow inventory verification."""
from pathlib import Path
import hashlib

class WorkflowError(RuntimeError): pass
REQUIRED_SKILLS = frozenset('context-usage cr-for-me cross-repository-impact-explorer evaluate-skill fix-my-pr handoff-implementation implement implement-orchestrator improve-product iterate maintain-product plan-orchestrator qa-for-me spec-plan super-agent'.split())
REQUIRED_ROLES = frozenset('architect code-reviewer contract-reviewer default developer diagnostician documentation-writer explorer plan-readiness-reviewer qa-agent security-reviewer'.split())
def verify_inventory(skills_dir: Path, roles_dir: Path) -> str:
    skills = {p.name for p in skills_dir.iterdir() if p.is_dir() and (p/'SKILL.md').is_file()}
    roles = {p.stem for p in roles_dir.glob('*.toml') if p.is_file()}
    if skills != REQUIRED_SKILLS or roles != REQUIRED_ROLES or (skills_dir/'herdr-session-manager').exists():
        raise WorkflowError('workflow inventory incomplete or includes retired Herdr integration')
    digest=hashlib.sha256()
    for path in sorted([*skills_dir.rglob('*'),*roles_dir.rglob('*')]):
        if path.is_symlink(): raise WorkflowError('symlink in workflow inventory')
        if path.is_file(): digest.update(path.relative_to(skills_dir.parent).as_posix().encode()); digest.update(path.read_bytes())
    agents = skills_dir.parent / "AGENTS.md"
    if not agents.is_file() or agents.is_symlink():
        raise WorkflowError("installed shared AGENTS.md is missing or unsafe")
    digest.update(agents.read_bytes())
    return digest.hexdigest()

def stage_workflow(source: Path, expected_revision: str, codex_home: Path) -> str:
    """Install the exact tracked workflow bundle into a private Codex home."""
    import os, subprocess, tarfile, io
    import re
    if not isinstance(expected_revision, str) or not re.fullmatch(r"[0-9a-f]{40}", expected_revision):
        raise WorkflowError("invalid workflow revision pin")
    if codex_home.is_symlink():
        raise WorkflowError("unsafe Codex home")
    if codex_home.exists() and (not codex_home.is_dir() or any(codex_home.iterdir())):
        raise WorkflowError("V3 Codex home must be empty before workflow staging")
    codex_home.mkdir(parents=True, mode=0o700, exist_ok=True)
    if codex_home.stat().st_mode & 0o077:
        raise WorkflowError("V3 Codex home permissions are too broad")
    resolved = source.resolve(strict=True)
    actual = subprocess.run(["git", "-C", str(resolved), "rev-parse", "HEAD"], check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    if actual != expected_revision: raise WorkflowError("workflow revision mismatch")
    archive = subprocess.run(["git", "-C", str(resolved), "archive", expected_revision, "ai", "scripts"], check=True, capture_output=True, timeout=20).stdout
    bundle = codex_home / "workflow-source"
    if bundle.exists() or bundle.is_symlink(): raise WorkflowError("workflow staging path already exists")
    bundle.mkdir(mode=0o700)
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as tar:
        members=tar.getmembers()
        for member in members:
            path=Path(member.name)
            if path.is_absolute() or ".." in path.parts or not (member.isfile() or member.isdir()): raise WorkflowError("unsafe workflow archive member")
        tar.extractall(bundle, members=members, filter="data")
    installer=bundle/'scripts/install_command_skills.sh'
    if not installer.is_file(): raise WorkflowError("pinned installer missing")
    skills=codex_home/'skills'; roles=codex_home/'agents'
    skills.mkdir(mode=0o700); roles.mkdir(mode=0o700)
    env=os.environ | {"CODEX_HOME":str(codex_home),"CODEX_SKILLS_DIR":str(skills),"CODEX_AGENTS_DIR":str(roles),"CODEX_AGENTS_FILE":str(codex_home/'AGENTS.md')}
    subprocess.run([str(installer),'--install-agents-md'],cwd=bundle,env=env,check=True,capture_output=True,timeout=30)
    return verify_inventory(skills,roles)

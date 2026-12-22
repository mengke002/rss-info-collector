"""
LLM客户端模块
支持多供应商 httpx 客户端池、双层模型策略 (fast_models / smart_models) 与多模型并行报告 (report_models)
"""
import json
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple, Union
import httpx

from .config import config

logger = logging.getLogger(__name__)

ModelTarget = Union[str, Dict[str, str]]
ModelSlotOrTarget = Union[ModelTarget, List[ModelTarget]]


class LLMClient:
    """统一的多供应商 LLM 客户端，支持快速和智能两种模型类型及跨渠道主备回退"""

    def __init__(self, app_config=None):
        """初始化多供应商 LLM 客户端"""
        self.logger = logging.getLogger(__name__)
        cfg = app_config or config

        try:
            self.llm_config = cfg.get_llm_config()
        except ValueError as e:
            self.logger.error(f"LLM配置获取失败: {e}")
            raise

        self.default_provider: str = self.llm_config['default_provider']
        self.providers: Dict[str, Dict[str, Any]] = self.llm_config['providers']
        self.timeout: float = float(self.llm_config.get('request_timeout', 240))

        self.fast_models: List[Dict[str, str]] = self.llm_config.get('fast_models', [])
        self.smart_models: List[Dict[str, str]] = self.llm_config.get('smart_models', [])
        self.report_model_slots: List[List[Dict[str, str]]] = self.llm_config.get('report_model_slots', [])
        self.report_models: List[str] = self.llm_config.get('report_models', [])

        self.fast_model: str = self.fast_models[0]['spec'] if self.fast_models else ''
        self.smart_model: str = self.smart_models[0]['spec'] if self.smart_models else ''

        # 按供应商创建独立 httpx 客户端和完整的 chat/completions URL（避免前导 '/' 丢弃子路径）
        self.http_clients: Dict[str, httpx.Client] = {}
        self.endpoints: Dict[str, str] = {}
        for provider_name, pcfg in self.providers.items():
            provider_timeout = float(pcfg['timeout']) if pcfg.get('timeout') else self.timeout
            base_url = pcfg['base_url'].rstrip('/')
            self.endpoints[provider_name] = f"{base_url}/chat/completions"
            self.http_clients[provider_name] = httpx.Client(
                headers={
                    "Authorization": f"Bearer {pcfg['api_key']}",
                    "Content-Type": "application/json",
                },
                timeout=provider_timeout,
            )

        if not self.http_clients:
            raise ValueError("未初始化任何可用的 LLM 供应商客户端")

        self.logger.info(f"LLM多供应商客户端初始化成功，共加载 {len(self.http_clients)} 个可用渠道")
        for provider_name, endpoint in self.endpoints.items():
            self.logger.info(f"  - Provider [{provider_name}]: endpoint={endpoint}")
        self.logger.info(f"Fast Models: {[m['spec'] for m in self.fast_models]}")
        self.logger.info(f"Smart Models: {[m['spec'] for m in self.smart_models]}")
        self.logger.info(f"Report Models: {self.report_models}")

    def _normalize_target(self, target: ModelTarget) -> Dict[str, str]:
        if isinstance(target, dict):
            provider = str(target.get('provider') or self.default_provider).strip().lower()
            model = str(target.get('model') or '').strip()
            if not model:
                raise ValueError(f"模型配置缺少 model 字段: {target}")
            return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

        text = str(target).strip()
        if not text:
            raise ValueError("模型名称不能为空")

        if '::' in text:
            provider, model = text.split('::', 1)
            provider = provider.strip().lower()
            model = model.strip()
        else:
            provider = self.default_provider
            model = text

        if not provider or not model:
            raise ValueError(f"无效的模型路由格式: {target}")

        return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

    def _normalize_candidates(self, target_or_list: ModelSlotOrTarget) -> List[Dict[str, str]]:
        raw_items: List[ModelTarget] = []
        if isinstance(target_or_list, list):
            for item in target_or_list:
                if isinstance(item, str) and '|' in item:
                    raw_items.extend([p.strip() for p in item.split('|') if p.strip()])
                else:
                    raw_items.append(item)
        elif isinstance(target_or_list, str) and '|' in target_or_list:
            raw_items.extend([p.strip() for p in target_or_list.split('|') if p.strip()])
        else:
            raw_items.append(target_or_list)

        candidates: List[Dict[str, str]] = []
        seen = set()
        for item in raw_items:
            normalized = self._normalize_target(item)
            if normalized['spec'] not in seen:
                seen.add(normalized['spec'])
                candidates.append(normalized)
        return candidates

    def _resolve_client(self, target: ModelTarget) -> Tuple[str, str, str, httpx.Client, str]:
        normalized = self._normalize_target(target)
        provider = normalized['provider']
        model_name = normalized['model']
        spec = normalized['spec']

        http_client = self.http_clients.get(provider)
        endpoint = self.endpoints.get(provider)
        if http_client is None or not endpoint:
            available = ', '.join(sorted(self.http_clients.keys()))
            raise ValueError(f"模型 {spec} 指向的供应商 '{provider}' 未启用或未配置（当前可用: {available}）")

        return provider, model_name, spec, http_client, endpoint

    def call_llm(
        self,
        prompt: str,
        model_type: str = 'fast',
        temperature: float = 0.3,
        model_override: Optional[ModelSlotOrTarget] = None,
    ) -> Dict[str, Any]:
        """调用LLM进行分析（支持 fast / smart 跨渠道回退及 model_override 精确路由/槽位回退）"""
        if model_type not in ['fast', 'smart']:
            raise ValueError("model_type 必须是 'fast' 或 'smart'")

        if model_override is not None:
            candidates = self._normalize_candidates(model_override)
            task_label = 'report_slot'
        elif model_type == 'fast':
            candidates = list(self.fast_models)
            task_label = 'fast_models'
        else:
            candidates = list(self.smart_models)
            task_label = 'smart_models'

        if not candidates:
            error_msg = f"未配置可用的模型 (model_type={model_type}, override={model_override})"
            self.logger.error(error_msg)
            return {'success': False, 'error': error_msg, 'model': str(model_override or model_type)}

        last_response: Dict[str, Any] = {'success': False, 'error': f'所有 {task_label} 模型均调用失败'}
        for index, candidate in enumerate(candidates):
            result = self._make_request(prompt, candidate, temperature)
            if result.get('success'):
                return result

            last_response = result
            if index < len(candidates) - 1:
                fallback_target = candidates[index + 1]['spec']
                self.logger.warning(
                    f"[{task_label}] 模型 {candidate['spec']} 失败，回退至 {fallback_target}"
                )

        return last_response

    def call_fast_model(self, prompt: str, temperature: float = 0.1) -> Dict[str, Any]:
        """调用快速模型进行信息提取"""
        return self.call_llm(prompt, 'fast', temperature)

    def call_smart_model(self, prompt: str, temperature: float = 0.5) -> Dict[str, Any]:
        """调用智能模型进行深度分析"""
        return self.call_llm(prompt, 'smart', temperature)

    def _make_request(self, prompt: str, model_target: ModelTarget, temperature: float) -> Dict[str, Any]:
        """执行具体的 LLM SSE 流式请求，带有重试机制"""
        try:
            provider, model_name, model_spec, http_client, endpoint = self._resolve_client(model_target)
        except Exception as e:
            return {'success': False, 'error': str(e), 'model': str(model_target)}

        max_retries = 3
        base_delay = 2.0

        for attempt in range(max_retries + 1):
            try:
                self.logger.info(f"调用LLM: {model_spec} (尝试 {attempt + 1}/{max_retries + 1})")
                self.logger.info(f"Prompt长度: {len(prompt)} 字符")

                request_data = {
                    "model": model_name,
                    "messages": [{"role": "user", "content": prompt}],
                    "stream": True,
                    "temperature": temperature,
                }

                full_response_content = ""
                reasoning_content_full = ""
                chunk_count = 0

                with http_client.stream("POST", endpoint, json=request_data) as response:
                    if response.status_code != 200:
                        response.raise_for_status()

                    for line in response.iter_lines():
                        if not line:
                            continue
                        if not line.startswith('data:'):
                            continue

                        line_data = line[len('data:'):].strip()
                        if not line_data:
                            continue
                        if line_data == '[DONE]':
                            break

                        try:
                            chunk = json.loads(line_data)
                        except json.JSONDecodeError:
                            self.logger.debug("跳过无法解析的chunk: %s", line_data[:120])
                            continue

                        try:
                            choices = chunk.get('choices') or []
                            if not choices:
                                continue

                            delta = choices[0].get('delta', {}) if choices else {}
                            reasoning_part = (
                                delta.get('reasoning_content')
                                or delta.get('thought')
                                or delta.get('reasoning')
                            )
                            if reasoning_part:
                                reasoning_content_full += reasoning_part

                            content_part = delta.get('content')
                            if content_part:
                                full_response_content += content_part
                                chunk_count += 1
                        except Exception as chunk_error:
                            self.logger.warning("Chunk处理异常，已跳过: %s", chunk_error)
                            continue

                clean_content = full_response_content.strip()
                if not clean_content and reasoning_content_full.strip():
                    clean_content = reasoning_content_full.strip()

                if not clean_content:
                    raise ValueError("LLM返回空响应")

                self.logger.info(
                    f"LLM调用完成 [{model_spec}] - 处理 {chunk_count} 个chunks，内容长度: {len(clean_content)} 字符"
                )
                return {
                    'success': True,
                    'content': clean_content,
                    'model': model_name,
                    'provider': provider,
                    'model_spec': model_spec,
                }

            except httpx.HTTPStatusError as e:
                status_code = e.response.status_code
                try:
                    error_body = e.response.text
                except Exception:
                    error_body = "无法读取响应体"

                if status_code in [429, 502, 503, 504] and attempt < max_retries:
                    delay = base_delay * (2 ** attempt)
                    self.logger.warning(
                        f"LLM API请求失败 [{model_spec}] ({status_code})，{delay}秒后重试... (尝试 {attempt + 1}/{max_retries + 1})"
                    )
                    time.sleep(delay)
                    continue
                error_msg = f"LLM API请求失败 [{model_spec}]: {status_code} - {error_body}"
                self.logger.error(error_msg)
                return {'success': False, 'error': error_msg, 'model': model_name, 'provider': provider, 'model_spec': model_spec}

            except (httpx.ConnectError, httpx.TimeoutException, httpx.ReadError) as e:
                if attempt < max_retries:
                    delay = base_delay * (2 ** attempt)
                    self.logger.warning(
                        f"网络错误 [{model_spec}]: {str(e)}，{delay}秒后重试... (尝试 {attempt + 1}/{max_retries})"
                    )
                    time.sleep(delay)
                    continue
                error_msg = f"网络连接错误 [{model_spec}]: {str(e)}"
                self.logger.error(error_msg)
                return {'success': False, 'error': error_msg, 'model': model_name, 'provider': provider, 'model_spec': model_spec}

            except Exception as e:
                error_msg = f"LLM客户端错误 [{model_spec}]: {str(e)}"
                self.logger.error(error_msg, exc_info=True)
                return {'success': False, 'error': error_msg, 'model': model_name, 'provider': provider, 'model_spec': model_spec}

        error_msg = f"经过 {max_retries + 1} 次尝试后 LLM [{model_spec}] 调用仍然失败"
        self.logger.error(error_msg)
        return {'success': False, 'error': error_msg, 'model': model_name, 'provider': provider, 'model_spec': model_spec}

    def extract_json_from_response(self, response_content: str) -> Optional[Dict[str, Any]]:
        """从LLM响应中提取JSON内容"""
        try:
            return json.loads(response_content.strip())
        except json.JSONDecodeError:
            pass

        json_pattern = r'```json\s*(.*?)\s*```'
        match = re.search(json_pattern, response_content, re.DOTALL | re.IGNORECASE)
        if match:
            try:
                return json.loads(match.group(1).strip())
            except json.JSONDecodeError:
                pass

        brace_pattern = r'\{.*\}'
        match = re.search(brace_pattern, response_content, re.DOTALL)
        if match:
            try:
                return json.loads(match.group(0))
            except json.JSONDecodeError:
                pass

        self.logger.warning("无法从LLM响应中提取有效JSON")
        return None

    def __del__(self):
        """清理资源"""
        if hasattr(self, 'http_clients'):
            for client in self.http_clients.values():
                try:
                    client.close()
                except Exception:
                    pass

    def get_report_models(self) -> List[str]:
        """返回用于最终报告生成的模型槽位列表"""
        if self.report_models:
            return list(self.report_models)
        return [model for model in [self.smart_model] if model]

    @staticmethod
    def get_model_display_name(model_name: Optional[str]) -> str:
        """为模型名称生成友好的展示名称（支持 provider::model 与 '|' 槽位格式）"""
        if not model_name:
            return 'LLM'

        name = model_name.strip()
        if '|' in name:
            name = name.split('|', 1)[0].strip()
        if '::' in name:
            name = name.split('::', 1)[1].strip()
        if '/' in name:
            name = name.split('/')[-1]
        if ':' in name:
            name = name.split(':')[0]

        name = re.sub(r'(?i)\ba(\d+(\.\d+)?)b\b', r'A\1B', name)
        name = re.sub(r'(?i)\b(\d+)x(\d+(\.\d+)?)b\b', r'\1x\2B', name)
        name = re.sub(r'(?i)\b(\d+(\.\d+)?)b\b', r'\1B', name)

        token_mappings = {
            r'(?i)\bdeepseek\b': 'DeepSeek',
            r'(?i)\bqwen\b': 'Qwen',
            r'(?i)\bkimi\b': 'Kimi',
            r'(?i)\bnemotron\b': 'Nemotron',
            r'(?i)\bgemini\b': 'Gemini',
            r'(?i)\bclaude\b': 'Claude',
            r'(?i)\bglm\b': 'GLM',
            r'(?i)\bgpt\b': 'GPT',
            r'(?i)\bhelium\b': 'Helium',
            r'(?i)\bflash\b': 'Flash',
            r'(?i)\blite\b': 'Lite',
            r'(?i)\blatest\b': 'Latest',
            r'(?i)\bpro\b': 'Pro',
            r'(?i)\bultra\b': 'Ultra',
            r'(?i)\bnext\b': 'Next',
            r'(?i)\bmax\b': 'Max',
            r'(?i)\bv(\d+(\.\d+)?)\b': r'V\1',
            r'(?i)\bk(\d+(\.\d+)?)\b': r'K\1',
        }
        for pattern, repl in token_mappings.items():
            name = re.sub(pattern, repl, name)
        name = re.sub(r'(?i)\bqwen(\d+(\.\d+)?)', r'Qwen\1', name)

        return name or model_name


def get_llm_client() -> Optional[LLMClient]:
    """获取LLM客户端实例（带缓存）"""
    global _cached_llm_client

    try:
        if _cached_llm_client is None:
            _cached_llm_client = LLMClient()
        return _cached_llm_client
    except Exception as e:
        logger.warning(f"LLM客户端初始化失败: {e}")
        _cached_llm_client = None
        return None


def get_report_model_names() -> List[str]:
    """便捷地获取可用于报告生成的模型列表"""
    client = get_llm_client()
    if not client:
        return []
    return client.get_report_models()


def call_llm(
    prompt: str,
    model_type: str = 'fast',
    temperature: float = 0.3,
    model_override: Optional[ModelSlotOrTarget] = None,
) -> Dict[str, Any]:
    """便捷的LLM调用函数"""
    client = get_llm_client()
    if not client:
        return {'success': False, 'error': 'LLM客户端初始化失败'}

    return client.call_llm(prompt, model_type, temperature, model_override=model_override)


_cached_llm_client: Optional[LLMClient] = None

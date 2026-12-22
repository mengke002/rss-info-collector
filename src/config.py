"""
配置管理模块
支持环境变量 > config.ini > 默认值的优先级机制
"""
import os
import re
import json
import logging
import configparser
from typing import Dict, Any, List, Optional
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

class Config:
    """配置管理类，支持环境变量优先级的配置加载"""
    
    def __init__(self, config_path: str = 'config.ini'):
        """初始化配置"""
        # 在本地开发环境中，可以加载.env文件
        load_dotenv()
        
        # 读取config.ini文件
        self.config_parser = configparser.ConfigParser()
        self.config_file = config_path
        
        # 如果config.ini文件存在，则读取
        if os.path.exists(self.config_file):
            try:
                self.config_parser.read(self.config_file, encoding='utf-8')
            except (configparser.Error, UnicodeDecodeError):
                pass

    @staticmethod
    def _to_bool(value: Any) -> bool:
        """将输入转换为布尔类型"""
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in {'1', 'true', 'yes', 'on'}
    
    def _get_config_value(self, section: str, key: str, env_var: str, default_value: Any, value_type=str) -> Any:
        """
        按优先级获取配置值：环境变量(非空) > config.ini(非空) > 默认值
        """
        # 1. 优先检查环境变量
        env_value = os.getenv(env_var)
        if env_value is not None and env_value.strip() != '':
            try:
                return value_type(env_value.strip()) if value_type is str else value_type(env_value)
            except (ValueError, TypeError):
                return default_value

        # 2. 检查config.ini文件
        try:
            if self.config_parser.has_section(section) and self.config_parser.has_option(section, key):
                config_value = self.config_parser.get(section, key)
                if config_value is not None and config_value.strip() != '':
                    try:
                        return value_type(config_value.strip()) if value_type is str else value_type(config_value)
                    except (ValueError, TypeError):
                        return default_value
        except (configparser.Error, UnicodeDecodeError):
            pass

        # 3. 返回默认值
        return default_value

    @staticmethod
    def _parse_bool(value: Any, default: bool = False) -> bool:
        if isinstance(value, bool):
            return value
        if value is None:
            return default
        text = str(value).strip().lower()
        if text in ('true', '1', 'yes', 'on'):
            return True
        if text in ('false', '0', 'no', 'off'):
            return False
        return default

    @staticmethod
    def _parse_model_spec(raw_spec: str, default_provider: str) -> Optional[Dict[str, str]]:
        if not raw_spec:
            return None
        cleaned = raw_spec.strip()
        if not cleaned:
            return None
        if '::' in cleaned:
            provider, model = cleaned.split('::', 1)
            provider = provider.strip().lower()
            model = model.strip()
        else:
            provider = default_provider.strip().lower()
            model = cleaned
        if not provider or not model:
            return None
        return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

    def _parse_model_chain(
        self,
        raw_value: str,
        default_provider: str,
        active_providers: Dict[str, Dict[str, Any]],
        task_label: str
    ) -> List[Dict[str, str]]:
        if not raw_value:
            return []
        items: List[Dict[str, str]] = []
        seen_specs = set()
        for token in re.split(r'[,\n]+', raw_value):
            parsed = self._parse_model_spec(token, default_provider)
            if not parsed:
                continue
            spec = parsed['spec']
            if spec in seen_specs:
                continue
            if parsed['provider'] not in active_providers:
                logger.warning(
                    f"[{task_label}] 跳过模型 {spec}：供应商 '{parsed['provider']}' 未启用或缺少 base_url/api_key"
                )
                continue
            seen_specs.add(spec)
            items.append(parsed)
        return items

    def _parse_report_slots(
        self,
        raw_value: str,
        default_provider: str,
        active_providers: Dict[str, Dict[str, Any]]
    ) -> List[List[Dict[str, str]]]:
        if not raw_value:
            return []
        slots: List[List[Dict[str, str]]] = []
        seen_primary_specs = set()
        for raw_slot in re.split(r'[,\n]+', raw_value):
            slot_text = raw_slot.strip()
            if not slot_text:
                continue
            slot_candidates: List[Dict[str, str]] = []
            seen_in_slot = set()
            for candidate_text in slot_text.split('|'):
                parsed = self._parse_model_spec(candidate_text, default_provider)
                if not parsed:
                    continue
                spec = parsed['spec']
                if spec in seen_in_slot:
                    continue
                if parsed['provider'] not in active_providers:
                    logger.warning(
                        f"[report_models] 跳过模型 {spec}：供应商 '{parsed['provider']}' 未启用或缺少 base_url/api_key"
                    )
                    continue
                seen_in_slot.add(spec)
                slot_candidates.append(parsed)
            if not slot_candidates:
                continue
            primary_spec = slot_candidates[0]['spec']
            if primary_spec in seen_primary_specs:
                continue
            seen_primary_specs.add(primary_spec)
            slots.append(slot_candidates)
        return slots

    def _load_llm_providers(self) -> Dict[str, Dict[str, Any]]:
        """加载并合并多供应商配置：config.ini < LLM_PROVIDERS_JSON < LLM_PROVIDER_<NAME>_*"""
        providers: Dict[str, Dict[str, Any]] = {}

        provider_prefix = 'llm.provider.'
        for section in self.config_parser.sections():
            if not section.lower().startswith(provider_prefix):
                continue
            provider_name = section[len(provider_prefix):].strip().lower()
            if not provider_name:
                continue
            entry = providers.setdefault(provider_name, {
                'name': provider_name,
                'enabled': True,
                'base_url': '',
                'api_key': '',
                'timeout': None,
            })
            if self.config_parser.has_option(section, 'enabled'):
                entry['enabled'] = self._parse_bool(self.config_parser.get(section, 'enabled'), default=True)
            if self.config_parser.has_option(section, 'base_url'):
                base_url = self.config_parser.get(section, 'base_url').strip()
                if base_url:
                    entry['base_url'] = base_url
            if self.config_parser.has_option(section, 'api_key'):
                api_key = self.config_parser.get(section, 'api_key').strip()
                if api_key:
                    entry['api_key'] = api_key
            if self.config_parser.has_option(section, 'timeout'):
                raw_timeout = self.config_parser.get(section, 'timeout').strip()
                if raw_timeout:
                    try:
                        entry['timeout'] = float(raw_timeout)
                    except ValueError:
                        pass

        providers_json_raw = os.getenv('LLM_PROVIDERS_JSON')
        if providers_json_raw and providers_json_raw.strip():
            try:
                parsed_json = json.loads(providers_json_raw)
                if not isinstance(parsed_json, dict):
                    raise ValueError("LLM_PROVIDERS_JSON 顶层必须是 JSON 对象")
                for raw_name, cfg in parsed_json.items():
                    if not isinstance(cfg, dict):
                        continue
                    provider_name = str(raw_name).strip().lower()
                    if not provider_name:
                        continue
                    entry = providers.setdefault(provider_name, {
                        'name': provider_name,
                        'enabled': True,
                        'base_url': '',
                        'api_key': '',
                        'timeout': None,
                    })
                    if 'enabled' in cfg and cfg['enabled'] is not None:
                        entry['enabled'] = self._parse_bool(cfg['enabled'], default=entry['enabled'])
                    if cfg.get('base_url'):
                        entry['base_url'] = str(cfg['base_url']).strip()
                    if cfg.get('api_key'):
                        entry['api_key'] = str(cfg['api_key']).strip()
                    if cfg.get('timeout') is not None and str(cfg['timeout']).strip() != '':
                        try:
                            entry['timeout'] = float(cfg['timeout'])
                        except (ValueError, TypeError):
                            pass
            except (json.JSONDecodeError, ValueError) as e:
                raise ValueError(f"环境变量 LLM_PROVIDERS_JSON 解析失败: {e}") from e

        env_pattern = re.compile(r'^LLM_PROVIDER_([A-Z0-9_]+)_(API_KEY|BASE_URL|ENABLED|TIMEOUT)$')
        for env_key, env_val in os.environ.items():
            if env_val is None or env_val.strip() == '':
                continue
            match = env_pattern.match(env_key)
            if not match:
                continue
            provider_name = match.group(1).lower()
            field = match.group(2)
            entry = providers.setdefault(provider_name, {
                'name': provider_name,
                'enabled': True,
                'base_url': '',
                'api_key': '',
                'timeout': None,
            })
            val = env_val.strip()
            if field == 'API_KEY':
                entry['api_key'] = val
            elif field == 'BASE_URL':
                entry['base_url'] = val
            elif field == 'ENABLED':
                entry['enabled'] = self._parse_bool(val, default=entry['enabled'])
            elif field == 'TIMEOUT':
                try:
                    entry['timeout'] = float(val)
                except ValueError:
                    pass

        return providers
    
    def get_database_config(self) -> Dict[str, Any]:
        """获取数据库配置，优先级：环境变量 > config.ini > 默认值"""
        config = {
            'host': self._get_config_value('database', 'host', 'DB_HOST', None),
            'user': self._get_config_value('database', 'user', 'DB_USER', None),
            'password': self._get_config_value('database', 'password', 'DB_PASSWORD', None),
            'database': self._get_config_value('database', 'database', 'DB_NAME', None),
            'port': self._get_config_value('database', 'port', 'DB_PORT', 3306, int),
            'charset': 'utf8mb4',
            'skip_table_check': self._get_config_value('database', 'skip_table_check', 'DB_SKIP_TABLE_CHECK', True, self._to_bool)
        }
        
        # 检查SSL模式
        ssl_mode = self._get_config_value('database', 'ssl_mode', 'DB_SSL_MODE', 'disabled')
        if ssl_mode.upper() == 'REQUIRED':
            config['ssl'] = {'mode': 'REQUIRED'}
        
        # 验证必需的数据库配置
        required_fields = ['host', 'user', 'password', 'database']
        missing_fields = [field for field in required_fields if config[field] is None]
        if missing_fields:
            raise ValueError(f"数据库核心配置缺失: {', '.join(missing_fields)}。请在环境变量或config.ini中设置。")
        
        return config
    
    def get_crawler_config(self) -> Dict[str, Any]:
        """获取爬虫配置，优先级：环境变量 > config.ini > 默认值"""
        return {
            'delay_seconds': self._get_config_value('crawler', 'delay_seconds', 'CRAWLER_DELAY_SECONDS', 2.0, float),
            'max_retries': self._get_config_value('crawler', 'max_retries', 'CRAWLER_MAX_RETRIES', 3, int),
            'timeout_seconds': self._get_config_value('crawler', 'timeout_seconds', 'CRAWLER_TIMEOUT_SECONDS', 30, int),
            'max_concurrent_requests': self._get_config_value('crawler', 'max_concurrent_requests', 'CRAWLER_MAX_CONCURRENT_REQUESTS', 5, int)
        }
    
    def get_data_retention_days(self) -> int:
        """获取数据保留天数，优先级：环境变量 > config.ini > 默认值"""
        return self._get_config_value('data_retention', 'days', 'DATA_RETENTION_DAYS', 30, int)
    
    def get_logging_config(self) -> Dict[str, str]:
        """获取日志配置，优先级：环境变量 > config.ini > 默认值"""
        return {
            'log_level': self._get_config_value('logging', 'log_level', 'LOGGING_LOG_LEVEL', 'INFO'),
            'log_file': self._get_config_value('logging', 'log_file', 'LOGGING_LOG_FILE', 'rss_crawler.log')
        }

    def get_rsshub_hosts(self) -> List[str]:
        """获取RSSHub实例列表"""
        hosts_str = self._get_config_value('rsshub', 'hosts', 'RSSHUB_HOSTS', 
                                          'https://rsshub.rssforever.com,https://rss.injahow.cn')
        return [host.strip() for host in hosts_str.split(',') if host.strip()]
    
    def get_feed_configs(self) -> Dict[str, Dict[str, Any]]:
        """
        获取所有RSS源配置, 遵循 环境变量 > config.ini > 默认值 的优先级.
        同时支持从config.ini动态发现未在代码中定义的源.
        """
        # 1. 定义默认/已知的源及其默认值
        default_feeds = {
            'betalist': {'rss_url': 'https://feeds.feedburner.com/BetaList', 'interval': 1800},
            'theverge': {'rss_url': 'https://www.theverge.com/rss/ai-artificial-intelligence/index.xml', 'interval': 1800},
            'indiehackers_alltime': {'rss_url': 'https://ihrss.io/top/all-time', 'interval': 2592000},
            'indiehackers_month': {'rss_url': 'https://ihrss.io/top/month', 'interval': 604800},
            'indiehackers_week': {'rss_url': 'https://ihrss.io/top/week', 'interval': 86400},
            'indiehackers_today': {'rss_url': 'https://ihrss.io/top/today', 'interval': 1800},
            'indiehackers_growth': {'rss_url': 'https://ihrss.io/group/growth', 'interval': 1800},
            'indiehackers_developers': {'rss_url': 'https://ihrss.io/group/developers', 'interval': 1800},
            'indiehackers_saas': {'rss_url': 'https://ihrss.io/group/saas-marketing', 'interval': 1800},
            'ycombinator': {'rss_url': '/hackernews', 'interval': 1800, 'use_rsshub': True},
            'techcrunch': {'rss_url': '/techcrunch/news', 'interval': 1800, 'use_rsshub': True},
            'techcrunch_ai': {'rss_url': 'https://techcrunch.com/category/artificial-intelligence/feed/', 'interval': 1800},
            'ezindie': {'rss_url': 'https://www.ezindie.com/feed/rss.xml', 'interval': 1800},
            'decohack': {'rss_url': 'https://decohack.com/feed/', 'interval': 1800},
        }

        # 2. 动态发现 `config.ini` 中的所有源
        all_feed_names = set(default_feeds.keys())
        if self.config_parser.has_section('feeds'):
            discovered_names = {key[:-4] for key in self.config_parser.options('feeds') if key.endswith('_rss')}
            all_feed_names.update(discovered_names)

        # 3. 为每个源构建最终配置, 应用优先级逻辑
        final_feeds = {}
        for name in all_feed_names:
            defaults = default_feeds.get(name, {})
            default_url = defaults.get('rss_url')
            default_interval = defaults.get('interval', 1800)

            # 构造用于查找的键
            config_key_rss = f"{name}_rss"
            env_var_rss = config_key_rss.upper()
            config_key_interval = f"{name}_interval"
            env_var_interval = config_key_interval.upper()

            # 使用辅助函数按优先级获取值
            rss_url = self._get_config_value('feeds', config_key_rss, env_var_rss, default_url)
            interval = self._get_config_value('feeds', config_key_interval, env_var_interval, default_interval, int)
            
            if rss_url:
                final_feeds[name] = {
                    'rss_url': rss_url,
                    'interval': interval,
                    'use_rsshub': defaults.get('use_rsshub', False) # 从默认值继承, 不允许用户覆盖
                }
                # 分配特定策略
                if 'techcrunch' in name and name != 'techcrunch_ai':
                    final_feeds[name]['strategy'] = 'crawl4ai'
                elif 'ycombinator' in name:
                    final_feeds[name]['strategy'] = 'crawl4ai'
                else:
                    final_feeds[name]['strategy'] = 'requests'

        return final_feeds
    
    def get_executor_config(self) -> Dict[str, Any]:
        """获取执行器配置，优先级：环境变量 > config.ini > 默认值"""
        return {
            'max_workers': self._get_config_value('executor', 'max_workers', 'EXECUTOR_MAX_WORKERS', 10, int)
        }
    
    def get_max_workers(self) -> int:
        """获取并行工作线程数，优先级：环境变量 > config.ini > 默认值"""
        return self._get_config_value('executor', 'max_workers', 'EXECUTOR_MAX_WORKERS', 10, int)
    
    def get_llm_config(self) -> Dict[str, Any]:
        """获取多供应商 LLM 配置，优先级：环境变量 > config.ini > 默认值"""
        all_providers = self._load_llm_providers()
        active_providers = {
            name: cfg
            for name, cfg in all_providers.items()
            if cfg.get('enabled', True) and cfg.get('base_url') and cfg.get('api_key')
        }

        if not active_providers:
            raise ValueError(
                "未找到任何可用的 LLM 供应商配置。"
                "请通过环境变量 LLM_PROVIDERS_JSON（或 config.ini 中的 [llm.provider.<name>]）配置至少一个已启用的供应商。"
            )

        default_provider = self._get_config_value(
            'llm', 'default_provider', 'LLM_DEFAULT_PROVIDER', next(iter(active_providers.keys())), str
        ).lower()

        fast_models_raw = self._get_config_value('llm', 'fast_models', 'LLM_FAST_MODELS', '', str)
        smart_models_raw = self._get_config_value('llm', 'smart_models', 'LLM_SMART_MODELS', '', str)
        report_models_raw = self._get_config_value('llm', 'report_models', 'LLM_REPORT_MODELS', '', str)

        fast_models = self._parse_model_chain(fast_models_raw, default_provider, active_providers, 'fast_models')
        smart_models = self._parse_model_chain(smart_models_raw, default_provider, active_providers, 'smart_models')
        report_model_slots = self._parse_report_slots(report_models_raw, default_provider, active_providers)

        # 若未配置 report_models，则回退使用 smart_models
        if not report_model_slots and smart_models:
            report_model_slots = [[smart_models[0]]]
        # 若未配置 smart_models，则回退使用 report_model_slots 中的全部模型
        if not smart_models and report_model_slots:
            seen_smart = set()
            for slot in report_model_slots:
                for item in slot:
                    if item['spec'] not in seen_smart:
                        seen_smart.add(item['spec'])
                        smart_models.append(item)

        report_slot_strings = [" | ".join(item['spec'] for item in slot) for slot in report_model_slots]

        return {
            'default_provider': default_provider,
            'providers': active_providers,
            'all_providers': all_providers,
            'fast_models': fast_models,
            'smart_models': smart_models,
            'report_model_slots': report_model_slots,
            'report_models': report_slot_strings,
            'fast_model_name': fast_models[0]['spec'] if fast_models else '',
            'smart_model_name': smart_models[0]['spec'] if smart_models else '',
            'log_report_preview': self._get_config_value('llm', 'log_report_preview', 'LLM_LOG_REPORT_PREVIEW', False, self._to_bool),
            'max_content_length': self._get_config_value('llm', 'max_content_length', 'LLM_MAX_CONTENT_LENGTH', 380000, int),
            'request_timeout': self._get_config_value('llm', 'request_timeout', 'LLM_REQUEST_TIMEOUT', 240, int),
        }

    def _build_single_model_config(self, model_entry: Optional[Dict[str, str]], providers: Dict[str, Dict[str, Any]]) -> Dict[str, str]:
        if not model_entry:
            return {'provider': '', 'model_name': '', 'api_key': '', 'base_url': ''}
        provider_name = model_entry['provider']
        pcfg = providers.get(provider_name, {})
        return {
            'provider': provider_name,
            'model_name': model_entry['model'],
            'api_key': pcfg.get('api_key', ''),
            'base_url': pcfg.get('base_url', ''),
        }

    def get_fast_model_config(self) -> Dict[str, str]:
        """获取快速模型配置"""
        llm_config = self.get_llm_config()
        entry = llm_config['fast_models'][0] if llm_config['fast_models'] else None
        return self._build_single_model_config(entry, llm_config['providers'])

    def get_smart_model_config(self) -> Dict[str, str]:
        """获取智能模型配置"""
        llm_config = self.get_llm_config()
        entry = llm_config['smart_models'][0] if llm_config['smart_models'] else None
        return self._build_single_model_config(entry, llm_config['providers'])

    def get_notion_config(self) -> Dict[str, Any]:
        """获取 Notion 配置，优先级：环境变量 > config.ini > 默认值"""
        return {
            'integration_token': self._get_config_value('notion', 'integration_token', 'NOTION_INTEGRATION_TOKEN', None),
            'parent_page_id': self._get_config_value('notion', 'parent_page_id', 'NOTION_PARENT_PAGE_ID', None)
        }

    def get_weibo_config(self) -> Dict[str, Any]:
        """获取微博RSS配置，优先级：环境变量 > config.ini > 默认值"""
        # 获取用户ID列表
        user_ids_str = self._get_config_value('weibo', 'user_ids', 'WEIBO_USER_IDS', '1402400261')
        user_ids = [uid.strip() for uid in user_ids_str.split(',') if uid.strip()]

        # 获取RSSHub前缀列表（支持两个环境变量名：WEIBO_RSSHUB_PREFIXES 或 RSSHUB_PREFIXES）
        prefixes_str = self._get_config_value('weibo', 'rsshub_prefixes', 'WEIBO_RSSHUB_PREFIXES', '')
        if not prefixes_str:
            # 如果 WEIBO_RSSHUB_PREFIXES 为空，尝试读取 RSSHUB_PREFIXES
            prefixes_str = os.getenv('RSSHUB_PREFIXES', '')
        prefixes = [p.strip() for p in prefixes_str.split(',') if p.strip()]

        # 获取最大重试次数
        max_retries = self._get_config_value('weibo', 'max_retries', 'WEIBO_MAX_RETRIES', 5, int)

        return {
            'user_ids': user_ids,
            'rsshub_prefixes': prefixes,
            'max_retries': max_retries
        }

    def get_weibo_user_ids(self) -> List[str]:
        """获取微博用户ID列表"""
        return self.get_weibo_config()['user_ids']

    def get_rsshub_prefixes(self) -> List[str]:
        """获取RSSHub前缀列表"""
        return self.get_weibo_config()['rsshub_prefixes']



# 全局配置实例
config = Config()

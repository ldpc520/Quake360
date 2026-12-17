"""定时调度（APScheduler）

- 抓取：按 scrape_times_per_day 平均分配到 24 小时
- 验证：在 validate_hours 指定的小时各执行一次
配置保存后调用 setup_scheduler() 可重新加载并排程。
"""
import logging

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from config_manager import load_config, get_general_bool, get_general_int

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('scheduler')

# 中国时区：采集/验证/Token 每日校验的整点按北京时间走，不受容器 UTC 影响
TIMEZONE = 'Asia/Shanghai'

sched = BackgroundScheduler(timezone=TIMEZONE)


def scrape_hours(times):
    """每天采集 times 次时均匀分布的整点列表，恰好 times 个（1-24）。"""
    times = max(1, min(24, int(times)))
    return sorted({(i * 24) // times for i in range(times)})


def _scrape_job():
    try:
        from tasks import TaskBusy, run_scrape_pipeline
        run_scrape_pipeline()
    except TaskBusy:
        logger.info('采集任务跳过：已有任务在运行')
    except Exception as e:
        logger.error('采集任务失败: %s', e)


def _validate_job():
    try:
        from tasks import TaskBusy, run_validate
        run_validate()
    except TaskBusy:
        logger.info('验证任务跳过：已有任务在运行')
    except Exception as e:
        logger.error('验证任务失败: %s', e)


def _token_job():
    try:
        import token_auth
        token_auth.daily_check()
    except Exception as e:
        logger.error('Token 每日校验失败: %s', e)


def _failover_job():
    try:
        import ipscan_panel
        ipscan_panel.check_selected_nodes()
    except Exception as e:
        logger.error('节点自动切换检测失败: %s', e)


def setup_scheduler():
    sched.remove_all_jobs()
    cp = load_config()

    auto_scrape = cp.get('general', 'auto_scrape', fallback='true').strip().lower() in (
        '1', 'true', 'yes', 'on', '是',
    )

    if auto_scrape:
        times = cp.getint('general', 'scrape_times_per_day', fallback=3)
        for h in scrape_hours(times):
            sched.add_job(_scrape_job, CronTrigger(hour=h, minute=0, timezone=TIMEZONE),
                          id=f'scrape_{h}', replace_existing=True,
                          misfire_grace_time=1)  # 错过>1s不补跑，避免重启时白抓一次
            logger.info('已排程 采集: 每天 %02d:00', h)
    else:
        logger.info('自动采集已关闭，跳过定时采集排程（仍可在页面手动触发）')

    vh = cp.get('general', 'validate_hours', fallback='3')
    seen_hours = set()
    for part in vh.split(','):
        part = part.strip()
        if part.isdigit():
            hh = int(part) % 24
            if hh in seen_hours:
                continue
            seen_hours.add(hh)
            sched.add_job(_validate_job, CronTrigger(hour=hh, minute=15, timezone=TIMEZONE),
                          id=f'validate_{hh}', replace_existing=True,
                          misfire_grace_time=1)
            logger.info('已排程 验证: 每天 %02d:15', hh)

    if get_general_bool(cp, 'auto_failover', True):
        minutes = get_general_int(cp, 'failover_interval_min', 5, 1, 1440)
        sched.add_job(_failover_job, IntervalTrigger(minutes=minutes, timezone=TIMEZONE),
                      id='failover', replace_existing=True,
                      misfire_grace_time=60, max_instances=1)
        logger.info('已排程 节点自动切换检测: 每 %d 分钟', minutes)
    else:
        logger.info('节点自动切换已关闭')

    if not sched.running:
        sched.start()

    # 服务器级 Token 每日校验：每天 00:00 检查远端 Token 是否变化（变化则作废并要求重新激活）
    sched.add_job(_token_job, CronTrigger(hour=0, minute=0, timezone=TIMEZONE),
                  id='token_daily', replace_existing=True, misfire_grace_time=1)
    logger.info('已排程 Token 每日校验: 每天 00:00')

    logger.info('调度器已启动，当前任务数: %d', len(sched.get_jobs()))

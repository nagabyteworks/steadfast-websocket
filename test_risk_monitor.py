import unittest

from risk_monitor import RiskMonitor, evaluate


def rule(**overrides):
    base = {
        "tsym": "NIFTYCE", "instrument": "NFO|123", "side": "long", "entry": 100.0,
        "mode": "static", "slPrice": 90.0, "slPoints": None, "targetPrice": None,
        "trailPoints": None, "rev": 1,
    }
    base.update(overrides)
    return base


class EvaluateTests(unittest.TestCase):
    def test_reopened_long_price_paths(self):
        fixed = rule(entry=150, slPrice=140, targetPrice=170)
        self.assertEqual(evaluate(fixed, 140.01), (False, None))
        self.assertEqual(evaluate(fixed, 139), (False, "Stop-loss"))
        self.assertEqual(evaluate(fixed, 169.99), (False, None))
        self.assertEqual(evaluate(fixed, 171), (False, "Target"))

        trailing = rule(entry=150, slPrice=140, mode="trailing_sl", slPoints=10)
        self.assertEqual(evaluate(trailing, 165), (True, None))
        self.assertEqual(trailing["slPrice"], 155)
        self.assertEqual(evaluate(trailing, 160), (False, None))
        self.assertEqual(trailing["slPrice"], 155)
        self.assertEqual(evaluate(trailing, 155), (False, "Stop-loss"))

        target_trail = rule(entry=150, slPrice=140, mode="target_trail", targetPrice=170, trailPoints=5)
        self.assertEqual(evaluate(target_trail, 169.99), (False, None))
        self.assertEqual(evaluate(target_trail, 181), (True, None))
        self.assertEqual((target_trail["slPrice"], target_trail["targetPrice"]), (180, 185))
        self.assertEqual(evaluate(target_trail, 180), (False, "Stop-loss"))

    def test_target_trail_advances_stop_without_exiting(self):
        r = rule(mode="target_trail", targetPrice=120.0, trailPoints=5.0)
        self.assertEqual(evaluate(r, 119), (False, None))
        self.assertEqual(evaluate(r, 120), (True, None))
        self.assertEqual((r["slPrice"], r["targetPrice"]), (120.0, 125.0))
        self.assertEqual(evaluate(r, 126), (True, None))
        self.assertEqual((r["slPrice"], r["targetPrice"]), (125.0, 130.0))
        self.assertEqual(evaluate(r, 125), (False, "Stop-loss"))

    def test_target_trail_skips_milestones_on_a_price_gap(self):
        r = rule(mode="target_trail", targetPrice=120.0, trailPoints=5.0)
        evaluate(r, 131)
        self.assertEqual((r["slPrice"], r["targetPrice"]), (130.0, 135.0))

    def test_target_trail_for_short_positions(self):
        r = rule(side="short", entry=100.0, slPrice=110.0, mode="target_trail", targetPrice=80.0, trailPoints=5.0)
        evaluate(r, 80)
        self.assertEqual((r["slPrice"], r["targetPrice"]), (80.0, 75.0))
        self.assertEqual(evaluate(r, 80), (False, "Stop-loss"))

    def test_static_stop_and_target_exit(self):
        r = rule(targetPrice=120.0)
        self.assertEqual(evaluate(r, 90), (False, "Stop-loss"))
        self.assertEqual(evaluate(r, 120), (False, "Target"))

    def test_trailing_stop_follows_price_and_never_loosens(self):
        r = rule(mode="trailing_sl", slPoints=10.0)
        self.assertEqual(evaluate(r, 115), (True, None))
        self.assertEqual(r["slPrice"], 105.0)
        self.assertEqual(evaluate(r, 110), (False, None))
        self.assertEqual(r["slPrice"], 105.0)
        self.assertEqual(evaluate(r, 105), (False, "Stop-loss"))


    def test_rule_without_stop_loss_only_uses_target(self):
        r = rule(slPrice=None, targetPrice=120.0)
        self.assertEqual(evaluate(r, 50), (False, None))
        self.assertEqual(evaluate(r, 121), (False, "Target"))
        t = rule(slPrice=None, mode="target_trail", targetPrice=120.0, trailPoints=5.0)
        evaluate(t, 121)
        self.assertEqual(t["slPrice"], 120.0)

    def test_static_stop_and_target_for_short_positions(self):
        r = rule(side="short", slPrice=110.0, targetPrice=80.0)
        self.assertEqual(evaluate(r, 100), (False, None))
        self.assertEqual(evaluate(r, 110), (False, "Stop-loss"))
        self.assertEqual(evaluate(r, 80), (False, "Target"))

    def test_static_rule_never_moves_its_stop(self):
        r = rule(targetPrice=120.0)
        self.assertEqual(evaluate(r, 115), (False, None))
        self.assertEqual(r["slPrice"], 90.0)

    def test_trailing_stop_for_short_positions(self):
        r = rule(side="short", slPrice=110.0, mode="trailing_sl", slPoints=10.0)
        self.assertEqual(evaluate(r, 85), (True, None))
        self.assertEqual(r["slPrice"], 95.0)
        self.assertEqual(evaluate(r, 90), (False, None))
        self.assertEqual(r["slPrice"], 95.0)
        self.assertEqual(evaluate(r, 95), (False, "Stop-loss"))

    def test_trailing_stop_still_exits_at_target(self):
        r = rule(mode="trailing_sl", slPoints=10.0, targetPrice=120.0)
        self.assertEqual(evaluate(r, 120), (True, "Target"))

    def test_target_trail_does_not_move_before_target(self):
        r = rule(mode="target_trail", targetPrice=120.0, trailPoints=5.0)
        self.assertEqual(evaluate(r, 110), (False, None))
        self.assertEqual((r["slPrice"], r["targetPrice"]), (90.0, 120.0))

    def test_invalid_prices_never_trigger_or_update_protection(self):
        for price in (0, -1, float("nan"), float("inf"), True):
            r = rule(targetPrice=120.0)
            self.assertEqual(evaluate(r, price), (False, None))
            self.assertEqual((r["slPrice"], r["targetPrice"]), (90.0, 120.0))

    def test_non_advancing_target_trail_is_reported_without_mutating_rule(self):
        r = rule(mode="target_trail", targetPrice=120.0, trailPoints=0.001)
        monitor = RiskMonitor()
        monitor.sync([r])
        self.assertEqual(monitor.on_quote("123", 120.0), [])
        current = monitor.rules["NIFTYCE"]
        self.assertEqual((current["slPrice"], current["targetPrice"]), (90.0, 120.0))
        self.assertEqual(current["monitor_error"], "Invalid next target price")


class MonitorTests(unittest.TestCase):
    def test_broker_milestone_requires_the_exchange_as_well_as_the_token(self):
        monitor = RiskMonitor()
        monitor.sync([rule(tsym=name, instrument=f"{name}|123", requireExchange=True,
                           slPrice=None, targetPrice=120) for name in ("NFO", "BFO")])
        self.assertEqual(monitor.on_quote("123", 120), [])
        self.assertEqual([r["tsym"] for r, _, _ in monitor.on_quote("123", 120, "BFO")], ["BFO"])

    def test_rule_triggers_once_and_keeps_local_progress_for_same_rev(self):
        monitor = RiskMonitor()
        monitor.sync([rule(mode="target_trail", targetPrice=120.0, trailPoints=5.0)])
        monitor.on_quote("123", 121.0)
        self.assertEqual(len(monitor.take_dirty()), 1)
        monitor.sync([rule(mode="target_trail", targetPrice=120.0, trailPoints=5.0)])
        self.assertEqual(monitor.rules["NIFTYCE"]["slPrice"], 120.0)
        self.assertEqual(len(monitor.on_quote("123", 119.0)), 1)
        self.assertEqual(monitor.on_quote("123", 118.0), [])

    def test_user_edit_replaces_local_state(self):
        monitor = RiskMonitor()
        monitor.sync([rule()])
        monitor.sync([rule(slPrice=95.0, rev=2)])
        self.assertEqual(monitor.rules["NIFTYCE"]["slPrice"], 95.0)

    def test_trailing_progress_is_reported_once_and_ignores_other_tokens(self):
        monitor = RiskMonitor()
        monitor.sync([rule(mode="trailing_sl", slPoints=10.0)])
        self.assertEqual(monitor.on_quote("999", 150.0), [])
        monitor.on_quote("123", 115.0)
        self.assertEqual(monitor.take_dirty()[0]["slPrice"], 105.0)
        self.assertEqual(monitor.take_dirty(), [])

    def test_triggered_rule_is_not_reported_as_dirty(self):
        monitor = RiskMonitor()
        monitor.sync([rule(mode="trailing_sl", slPoints=10.0, targetPrice=120.0)])
        self.assertEqual(len(monitor.on_quote("123", 125.0)), 1)
        self.assertEqual(monitor.take_dirty(), [])


if __name__ == "__main__":
    unittest.main()


class TriggerRetryTests(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.monitor = RiskMonitor(clock=lambda: self.now)
        self.monitor.sync([rule(targetPrice=120.0)])

    def trigger(self):
        (hit,) = self.monitor.on_quote("123", 89.0)
        return hit[0]

    def test_unhandled_trigger_is_offered_again_while_the_rule_stays_armed_on_the_api(self):
        fired = self.trigger()
        self.assertEqual(self.monitor.on_quote("123", 88.0), [])
        self.monitor.finish_trigger(fired)

        self.now += 2
        self.monitor.sync([rule(targetPrice=120.0)])
        self.assertEqual(self.monitor.on_quote("123", 88.0), [])

        self.now += 4
        self.monitor.sync([rule(targetPrice=120.0)])
        self.assertEqual(len(self.monitor.on_quote("123", 88.0)), 1)

    def test_trigger_is_not_repeated_while_the_request_is_still_in_flight(self):
        self.trigger()
        self.now += 60
        self.monitor.sync([rule(targetPrice=120.0)])
        self.assertEqual(self.monitor.on_quote("123", 88.0), [])

    def test_a_rule_the_api_already_exited_is_dropped(self):
        fired = self.trigger()
        self.monitor.finish_trigger(fired)
        self.now += 60
        self.monitor.sync([])
        self.assertEqual(self.monitor.on_quote("123", 88.0), [])


class LotRuleTests(unittest.TestCase):
    def test_lots_sharing_an_instrument_trigger_independently(self):
        monitor = RiskMonitor()
        monitor.sync([
            rule(tsym="NIFTYCE:A1:L1", slPrice=90.0, rev="90||long|75"),
            rule(tsym="NIFTYCE:A1:L2", slPrice=80.0, rev="80||long|75"),
        ])
        hits = monitor.on_quote("123", 85.0)
        self.assertEqual([(hit[0]["tsym"], hit[1]) for hit in hits], [("NIFTYCE:A1:L1", "Stop-loss")])
        self.assertEqual([(hit[0]["tsym"], hit[1]) for hit in monitor.on_quote("123", 79.0)],
                         [("NIFTYCE:A1:L2", "Stop-loss")])

    def test_editing_a_lot_level_replaces_the_watched_level(self):
        monitor = RiskMonitor()
        monitor.sync([rule(tsym="L1", slPrice=90.0, rev="90||long|75")])
        monitor.sync([rule(tsym="L1", slPrice=95.0, rev="95||long|75")])
        self.assertEqual(len(monitor.on_quote("123", 94.0)), 1)

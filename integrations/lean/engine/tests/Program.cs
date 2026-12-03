using System.Text.Json;
using QuantConnect;
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Orders.Fills;
using QuantConnect.Securities;
using QuantConnect.Securities.Equity;
using QuantWitness.Lean.China;
using QuantWitness.Lean.CorporateActions;
using QuantWitness.LeanInput;
using QuantWitness.Lean.Research;

internal static class Program
{
    private static int _assertions;
    private static readonly Symbol Symbol = new(SecurityIdentifier.GenerateEquity("600000", Market.USA, mapSymbol: false), "600000");
    private static readonly DateOnly Day = new(2024, 1, 8);
    private static readonly DateOnly Next = new(2024, 1, 9);
    private static DateTime Utc(DateOnly day, int hour, int minute = 0) =>
        DateTime.SpecifyKind(day.ToDateTime(new TimeOnly(hour, minute)).AddHours(-8), DateTimeKind.Utc);

    private static void Equal<T>(T expected, T actual, string message)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual)) throw new Exception($"{message}：预期 {expected}，实际 {actual}");
        _assertions++;
    }

    private static void Throws<T>(Action action, string message) where T : Exception
    {
        try { action(); } catch (T) { _assertions++; return; }
        throw new Exception($"{message}：未拒绝");
    }

    private static ChinaRule Rule(DateOnly day, int commission = 300, int availableHour = 9, bool paused = false,
        int priceScale = 2, int settlementDays = 1, int priceTickUnits = 1, bool bounded = false,
        bool protectionRequired = false)
    {
        var parameters = new Dictionary<string, object?>
            {
                ["settlement_days"] = settlementDays, ["paused"] = paused, ["price_limit_mode"] = bounded ? "bounded" : "unbounded",
                ["market_protection_required"] = protectionRequired,
                ["price_scale"] = priceScale, ["price_tick_units"] = priceTickUnits, ["commission_ppm"] = commission, ["min_commission_units"] = 500,
                ["market_order_allowed"] = true,
                ["sell_tax_ppm"] = 1000, ["transfer_fee_ppm"] = 10, ["buy_min_quantity"] = 100,
                ["buy_quantity_step"] = 100, ["buy_max_quantity"] = 1000000, ["sell_min_quantity"] = 100,
                ["sell_quantity_step"] = 100, ["sell_max_quantity"] = 1000000, ["sell_remainder_allowed"] = true
            };
        if (bounded)
        {
            parameters["reference_previous_close_units"] = 1000;
            parameters["reference_price_available_at"] = new DateTimeOffset(Utc(day, availableHour)).ToString("O");
            parameters["price_limit_ratio_ppm"] = 100000;
            parameters["price_limit_rounding"] = "half_up_to_quote_unit";
            parameters["low_limit_units"] = 900;
            parameters["high_limit_units"] = 1100;
        }
        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(new
        {
            instrument_id = "600000.XSHG", effective_from = day.ToString("yyyy-MM-dd"), effective_to = day.ToString("yyyy-MM-dd"),
            available_at = new DateTimeOffset(Utc(day, availableHour)).ToString("O"), parameters
        }));
        return ChinaRule.Parse(doc.RootElement);
    }

    private static void DynamicRules()
    {
        var loads = new List<DateOnly>();
        var book = new ChinaRuleBook(new[] { Day, Next }, day => loads.Add(day), (day, _) =>
            day == Day ? new[] { Rule(day) } : new[] { Rule(day, 900, 10) });
        book.AdvanceTime(Utc(Day, 9));
        Equal("2024-01-08", string.Join(',', loads.Select(day => day.ToString("yyyy-MM-dd"))), "空仓无订单的首日仍交接金融规则");
        Equal(300m, book.Resolve("600000.XSHG", Utc(Day, 15)).CommissionPpm, "首日规则");
        Equal(300m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 9, 30)).CommissionPpm, "次日新规则不可见时保留旧费率");
        Throws<InvalidOperationException>(() => book.Resolve("600000.XSHG", Utc(Next, 9, 30)), "旧费率不能授予当日交易资格");
        Equal(900m, book.Resolve("600000.XSHG", Utc(Next, 10)).CommissionPpm, "新费率按可见时间切换");
        Equal(2, loads.Count, "每日规则只交接一次");

        var historicalLazy = new ChinaRuleBook(new[] { Day, Next }, _ => { }, (day, _) => day == Day
            ? new[] { Rule(Day) } : new[] { Rule(Next, 900, 10) });
        historicalLazy.AdvanceTime(Utc(Day, 9));
        Equal(300m, historicalLazy.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 9, 30)).CommissionPpm,
            "首日未交易仍可在次日按需回读历史冻结规则估费");
        var duplicate = new ChinaRuleBook(new[] { Day, Next }, _ => { }, (day, _) => day == Day
            ? new[] { Rule(Day), Rule(Day) } : new[] { Rule(Next, 900, 10) });
        duplicate.AdvanceTime(Utc(Day, 9));
        Throws<InvalidOperationException>(() => duplicate.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 9, 30)),
            "交接原有重复规则不能被去重掩盖歧义");
        Throws<InvalidOperationException>(() => book.Resolve("600000.XSHG", Utc(Day, 15)), "规则消费时钟不能倒退");
    }

    private static void FeeEstimateSelection()
    {
        ChinaRule Version(int commission, int availableHour, int? validHour = null, int? untilHour = null)
        {
            using var doc = JsonDocument.Parse(JsonSerializer.Serialize(new {
                instrument_id = "600000.XSHG", effective_from = Next.ToString("yyyy-MM-dd"),
                effective_to = Next.ToString("yyyy-MM-dd"),
                available_at = new DateTimeOffset(Utc(Next, availableHour)).ToString("O"),
                valid_from = validHour.HasValue ? new DateTimeOffset(Utc(Next, validHour.Value)).ToString("O") : null,
                valid_to = untilHour.HasValue ? new DateTimeOffset(Utc(Next, untilHour.Value)).ToString("O") : null,
                parameters = Rule(Next, commission).Parameters
            }));
            return ChinaRule.Parse(doc.RootElement);
        }
        var calendar = new[] { Next, Day, Next };
        var book = new ChinaRuleBook(calendar, new[] { Rule(Day), Version(400, 9), Version(500, 9, 10, 11),
            Version(600, 9, 12), Version(900, 14), Version(400, 9) });
        Equal(300m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 8)).CommissionPpm, "当日规则未可见时回溯交易日");
        Throws<InvalidOperationException>(() => book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 9)), "最高优先级并列时拒绝估费");
        Equal(500m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 10)).CommissionPpm, "相同可见时间选择较晚已生效时段");
        Equal(500m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 11)).CommissionPpm, "已结束时段仍可估费");
        Throws<InvalidOperationException>(() => book.Resolve("600000.XSHG", Utc(Next, 11)), "估费不改变当前交易歧义拒绝");
        Equal(600m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 12)).CommissionPpm, "时段生效前不可提前切换");
        Equal(900m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 14)).CommissionPpm, "最新可见版本优先");
        Equal(900m, book.ResolveForFeeEstimate("600000.XSHG", Utc(Next.AddDays(2), 9)).CommissionPpm, "日历结束后沿用最近交易日估费");
        Throws<InvalidOperationException>(() => book.ResolveForFeeEstimate("600000.XSHG", Utc(Day.AddDays(-1), 15)), "日历开始前没有估费依据");
        var ended = new ChinaRuleBook(calendar, new[] { Version(500, 9, 10, 11) });
        Equal(500m, ended.ResolveForFeeEstimate("600000.XSHG", Utc(Next, 11)).CommissionPpm, "结束时点可保留历史费率");
        Throws<InvalidOperationException>(() => ended.Resolve("600000.XSHG", Utc(Next, 11)), "已结束时段不授予交易资格");
    }

    private sealed class ConfigProvider(SubscriptionDataConfig config) : ISubscriptionDataConfigProvider
    {
        public List<SubscriptionDataConfig> GetSubscriptionDataConfigs(Symbol symbol, bool includeInternalConfigs = false) => new() { config };
    }

    private sealed class EmptyOrders : IOrderProcessor
    {
        public int OrdersCount => 0;
        public OrderTicket Process(OrderRequest request) => throw new NotSupportedException();
        public Order GetOrderById(int orderId) => null!;
        public List<Order> GetOrdersByBrokerageId(string brokerageId) => new();
        public IEnumerable<OrderTicket> GetOrderTickets(Func<OrderTicket, bool>? filter = null) => Array.Empty<OrderTicket>();
        public IEnumerable<OrderTicket> GetOpenOrderTickets(Func<OrderTicket, bool>? filter = null) => Array.Empty<OrderTicket>();
        public OrderTicket GetOrderTicket(int orderId) => null!;
        public IEnumerable<Order> GetOrders(Func<Order, bool>? filter = null) => Array.Empty<Order>();
        public List<Order> GetOpenOrders(Func<Order, bool>? filter = null) => new();
        public ProjectedHoldings GetProjectedHoldings(Security security) => throw new NotSupportedException();
    }

    private sealed class Fixture
    {
        public readonly Equity Security;
        public readonly ChinaAStockModels Models;
        public readonly SecurityPortfolioManager Portfolio;
        private readonly TimeKeeper _clock = new(Utc(Next, 9, 30), TimeZones.Shanghai);
        private readonly ConfigProvider _provider;
        public Fixture(Resolution resolution = Resolution.Daily, bool paused = false, int priceScale = 2,
            int settlementDays = 1, int priceTickUnits = 1, IEnumerable<ChinaRule>? rules = null,
            Func<Symbol, decimal>? lockedBonus = null)
        {
            var securities = new SecurityManager(_clock);
            Portfolio = new SecurityPortfolioManager(securities, new SecurityTransactionManager(null!, securities), new AlgorithmSettings());
            Portfolio.Transactions.SetOrderProcessor(new EmptyOrders());
            Portfolio.SetAccountCurrency("CNY", 100000);
            var hours = Enum.GetValues<DayOfWeek>().ToDictionary(day => day,
                day => new LocalMarketHours(day,
                    new MarketHoursSegment(MarketHoursState.Market, TimeSpan.FromHours(9.5), TimeSpan.FromHours(11.5)),
                    new MarketHoursSegment(MarketHoursState.Market, TimeSpan.FromHours(13), TimeSpan.FromHours(15))));
            var exchange = new SecurityExchangeHours(TimeZones.Shanghai, Array.Empty<DateTime>(), hours,
                new Dictionary<DateTime, TimeSpan>(), new Dictionary<DateTime, TimeSpan>());
            var config = new SubscriptionDataConfig(typeof(TradeBar), Symbol, resolution, TimeZones.Shanghai,
                TimeZones.Shanghai, false, false, false, dataNormalizationMode: DataNormalizationMode.Raw);
            _provider = new ConfigProvider(config);
            Security = new Equity(exchange, config, Portfolio.CashBook["CNY"],
                new SymbolProperties("内存证券", "CNY", 1, 0.01m, 1, "600000", 1), Portfolio.CashBook,
                RegisteredSecurityDataTypesProvider.Null, Exchange.UNKNOWN);
            Security.SetLocalTimeKeeper(_clock.GetLocalTimeKeeper(TimeZones.Shanghai));
            securities.Add(Symbol, Security);
            Models = new ChinaAStockModels(new ChinaRuleBook(new[] { Day, Next }, rules ?? new[] {
                Rule(Day, priceScale: priceScale, settlementDays: settlementDays, priceTickUnits: priceTickUnits),
                Rule(Next, paused: paused, priceScale: priceScale, settlementDays: settlementDays, priceTickUnits: priceTickUnits) }),
                _ => "600000.XSHG", lockedBonus ?? (_ => 0), _ => priceScale == 3 ? "cn_etf" : "cn_stock");
            Models.ConfigureExecution(10, 0, 1);
            Models.InitializeSecurity(Security);
            Models.BindPortfolio(Portfolio);
        }
        public void Set(BaseData bar)
        {
            // 正式TimeSlice按订阅类型缓存，再更新证券价格。
            Security.Cache.AddDataList(new List<BaseData> { bar }, typeof(TradeBar), false);
            Security.SetMarketPrice(bar);
        }
        public void Clock(int hour, int minute = 0) => _clock.SetUtcDateTime(Utc(Next, hour, minute));
        public OrderEvent Fill(Order order) => Models.FillModel.Fill(new FillModelParameters(Security, order, _provider, TimeSpan.FromDays(1), null)).Single();
        public static MarketOrder Order(decimal quantity = 100, decimal? budget = null, decimal? protection = null)
        {
            var order = new MarketOrder(Symbol, quantity, Utc(Day, 15), properties: new ChinaOrderProperties
                { BudgetCny = budget, ProtectionPrice = protection, TimeInForce = TimeInForce.Day, DailyOpenDecision = true });
            typeof(QuantConnect.Orders.Order).GetProperty(nameof(QuantConnect.Orders.Order.Id))!.SetValue(order, 10);
            return order;
        }
    }

    private static void IntradayStockRules()
    {
        ChinaRule Segment(int hour, int minute, int untilHour, bool paused, int commission)
        {
            using var document = JsonDocument.Parse(JsonSerializer.Serialize(new {
                instrument_id = "600000.XSHG", effective_from = "2024-01-09", effective_to = "2024-01-09",
                available_at = new DateTimeOffset(Utc(Next, hour, minute)).ToString("O"),
                valid_from = new DateTimeOffset(Utc(Next, hour, minute)).ToString("O"),
                valid_to = new DateTimeOffset(Utc(Next, untilHour)).ToString("O"),
                parameters = Rule(Next, commission: commission, paused: paused).Parameters
            }));
            return ChinaRule.Parse(document.RootElement);
        }
        var fixture = new Fixture(Resolution.Minute, rules: new[] {
            Rule(Day), Segment(9, 30, 10, false, 300), Segment(10, 0, 11, true, 300),
            Segment(11, 0, 16, false, 9000) });
        OrderEvent FillAt(int hour, int minute)
        {
            fixture.Clock(hour, minute);
            var end = Next.ToDateTime(new TimeOnly(hour, minute));
            fixture.Set(new TradeBar(end.AddMinutes(-1), Symbol, 10, 10, 10, 10, 100_000_000, TimeSpan.FromMinutes(1)));
            return fixture.Fill(Fixture.Order());
        }
        Equal(100m, FillAt(9, 59).FillQuantity, "停牌前完整分钟正常成交");
        Equal(0m, FillAt(10, 1).FillQuantity, "日内停牌后不成交");
        Equal(0m, FillAt(11, 0).FillQuantity, "复牌时不能回填跨停牌分钟");
        var resumed = FillAt(11, 1);
        Equal(100m, resumed.FillQuantity, "复牌后首个完整分钟恢复成交");
        Equal(9.03m, resumed.OrderFee.Value.Amount, "复牌成交使用新可见费率");
    }

    private static void OrderRestrictions()
    {
        ChinaRule Restricted(bool marketAllowed)
        {
            var parameters = JsonSerializer.Deserialize<Dictionary<string, object?>>(Rule(Next).Parameters.GetRawText())!;
            parameters["market_order_allowed"] = marketAllowed;
            using var doc = JsonDocument.Parse(JsonSerializer.Serialize(new {
                instrument_id="600000.XSHG", effective_from="2024-01-09", effective_to="2024-01-09",
                available_at="2024-01-09T09:00:00+08:00", parameters
            }));
            return ChinaRule.Parse(doc.RootElement);
        }
        Order Candidate(int index, int hour = 9, int minute = 30)
        {
            var at = Utc(Next, hour, minute);
            Order order = index switch {
                0 => new MarketOrder(Symbol, 100, at),
                1 => new LimitOrder(Symbol, 100, 11m, at),
                _ => new MarketOnOpenOrder(Symbol, 100, at)
            };
            typeof(Order).GetProperty(nameof(Order.Id))!.SetValue(order, 10);
            return order;
        }
        for (var index = 0; index < 3; index++)
        {
            var allowed = new Fixture(Resolution.Minute, rules: new[] { Restricted(true) });
            var order = index == 2 ? Candidate(index, 9, 29) : Candidate(index);
            Equal(true, allowed.Models.BrokerageModel.CanSubmitOrder(allowed.Security, order, out _), "盘中普通委托与盘前显式开盘单均可申报");
            allowed.Clock(9, 31);
            allowed.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10, 10, 10, 10, 100_000_000, TimeSpan.FromMinutes(1)));
            Equal(100m, allowed.Fill(order).FillQuantity, $"{order.Type}使用完成分钟成交");
            if (index == 2) continue;
            foreach (var (hour, minute) in new[] { (9, 29), (11, 30), (12, 0), (15, 0), (15, 1) })
            {
                var closed = Candidate(index, hour, minute);
                Equal(false, allowed.Models.BrokerageModel.CanSubmitOrder(allowed.Security, closed, out var message),
                    $"{closed.Type}在{hour:D2}:{minute:D2}拒绝新单");
                Equal("ChinaRuleRejected", message.Code, "闭市拒单使用中国规则错误码");
                Equal(true, message.Message.Contains("常规交易时段"), "闭市拒单给出原因");
                var change = new UpdateOrderRequest(closed.Time, order.Id, new UpdateOrderFields { Quantity = 200 });
                Equal(false, allowed.Models.BrokerageModel.CanUpdateOrder(allowed.Security, order, change, out message),
                    "已受理订单按改单发生的时刻判断交易时段");
                Equal("ChinaRuleRejected", message.Code, "闭市改单使用中国规则错误码");
            }
            Equal(true, allowed.Models.BrokerageModel.CanSubmitOrder(allowed.Security, Candidate(index, 13, 0), out _),
                "午后开市边界恢复申报");
        }
        var prohibited = new Fixture(Resolution.Minute, rules: new[] { Restricted(false) });
        Equal(false, prohibited.Models.BrokerageModel.CanSubmitOrder(prohibited.Security, Candidate(0), out _), "市场禁止市价申报时拒绝市价订单");
        Equal(true, prohibited.Models.BrokerageModel.CanSubmitOrder(prohibited.Security, Candidate(1), out _), "禁止市价不影响限价订单");
        prohibited.Clock(9, 31);
        prohibited.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10, 10, 10, 10, 100_000_000, TimeSpan.FromMinutes(1)));
        Equal(0m, prohibited.Fill(Candidate(0)).FillQuantity, "实际分钟撮合仍执行市价法律限制");
        var update = new UpdateOrderRequest(Utc(Next, 9, 31), 10, new UpdateOrderFields { Quantity=200 });
        Equal(false, prohibited.Models.BrokerageModel.CanUpdateOrder(prohibited.Security, Candidate(0), update, out _), "改单不能绕过市价法律限制");
    }

    private static void DelistedZeroValuation()
    {
        var ending = new LeanStrategyHost.StockLifecycle(Day, new DateTimeOffset(Utc(Day, 15)), "synthetic-lifecycle");
        Equal(false, ending.IsEffective(new DateTimeOffset(Utc(Day, 15))), "上市末日仍不归零");
        Equal(true, ending.IsEffective(new DateTimeOffset(Utc(Next, 9, 30))), "已确认退市的后续会话归零");
        var late = ending with { AvailableAt = new DateTimeOffset(Utc(Next, 10)) };
        Equal(false, late.IsEffective(new DateTimeOffset(Utc(Next, 9, 30))), "退市证据尚不可见时不归零");
        Equal(true, late.IsEffective(late.AvailableAt), "退市证据可见后才归零");
        var closed = new Fixture(Resolution.Minute, rules: new[] { Rule(Day) });
        closed.Models.IsDelisted = (_, utc) => ending.IsEffective(new DateTimeOffset(utc));
        closed.Security.Holdings.SetHoldings(10m, 100m);
        Equal(0m, closed.Models.SellableQuantity(closed.Security, Utc(Next, 9, 30)), "退市后无当日规则仍能返回零可卖量");
        var deadOrder = Fixture.Order();
        typeof(Order).GetProperty(nameof(Order.Time))!.SetValue(deadOrder, Utc(Next, 9, 30));
        Equal(false, closed.Models.BrokerageModel.CanSubmitOrder(closed.Security, deadOrder, out _), "退市后在读取缺失规则前拒绝新单");
        closed.Clock(9, 31);
        closed.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10, 10, 10, 10, 100_000_000, TimeSpan.FromMinutes(1)));
        Equal(0m, closed.Fill(Fixture.Order()).FillQuantity, "未完成旧单不能在退市后成交");
        var fixture = new Fixture();
        fixture.Security.Holdings.SetHoldings(10m, 100m);
        fixture.Security.Holdings.UpdateMarketPrice(10m);
        var cash = new CorporateActionEvent {
            ActionId="delisted-cash", Revision=1, Kind="cash_dividend", Symbol=Symbol.Value,
            AvailableAt=new DateTimeOffset(Utc(Day, 9)), RecordAt=new DateTimeOffset(Utc(Day, 15)),
            ExAt=new DateTimeOffset(Utc(Next, 9, 30)), CashPayAt=new DateTimeOffset(Utc(Next, 11)),
            CashPerShare=0.2m, SourceRef="synthetic-cash"
        };
        var bonus = cash with { ActionId="delisted-bonus", Kind="stock_dividend", CashPerShare=0,
            CashPayAt=null, RatioNumerator=2, RatioDenominator=1,
            SharesArrivalAt=new DateTimeOffset(Utc(Next, 12)), SharesSellableAt=new DateTimeOffset(Utc(Next, 13)) };
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { cash, bonus });
        processor.IsDelisted = (_, at) => ending.IsEffective(at);
        processor.CaptureRecord(cash.RecordAt);
        processor.Advance(cash.ExAt);
        fixture.Security.Holdings.UpdateMarketPrice(0m);
        fixture.Portfolio.InvalidateTotalPortfolioValue();
        var value = processor.GetValuation(cash.ExAt);
        Equal(100m, fixture.Security.Holdings.Quantity, "退市零估值保留账簿股份");
        Equal(100000m, fixture.Portfolio.CashBook["CNY"].Amount, "退市零估值不产生现金");
        Equal(0m, fixture.Security.Holdings.HoldingsValue, "LEAN账户中的剩余股份价值归零");
        Equal(20m, value.CashReceivable, "已登记现金权益独立保留");
        Equal(100m, value.PendingBonusQuantity, "待到账股份保留数量");
        Equal(0m, value.PendingBonusValue, "退市后的待到账股份价值为零");
        Equal(100020m, value.TotalEquity, "账户权益包含真实现金应收");
        processor.Advance(cash.CashPayAt!.Value);
        Equal(100020m, fixture.Portfolio.CashBook["CNY"].Amount, "真实派息日继续现金到账");
        processor.Advance(bonus.SharesArrivalAt!.Value);
        value = processor.GetValuation(bonus.SharesArrivalAt.Value);
        Equal(200m, fixture.Security.Holdings.Quantity, "真实股份到账后仍保留数量");
        Equal(0m, value.LockedBonusValue, "退市后的锁定股份价值为零");
        var ordinary = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { cash });
        ordinary.CaptureRecord(cash.RecordAt);
        Throws<InvalidOperationException>(() => ordinary.Advance(cash.ExAt), "普通缺价不享受退市估值豁免");
    }

    private static void EntitlementDiagnostics()
    {
        var fixture = new Fixture();
        fixture.Security.Holdings.SetHoldings(10m, 100m);
        var original = new CorporateActionEvent {
            ActionId="cash-revision", Revision=1, Kind="cash_dividend", Symbol=Symbol.Value,
            AvailableAt=new DateTimeOffset(Utc(Day, 9)), RecordAt=new DateTimeOffset(Utc(Day, 15)),
            ExAt=new DateTimeOffset(Utc(Next, 10)), CashPayAt=new DateTimeOffset(Utc(Next, 11)),
            CashPerShare=0.1m, SourceRef="synthetic-original"
        };
        var revised = original with {Revision=2, AvailableAt=new DateTimeOffset(Utc(Next, 9)),
            CashPerShare=0.2m, SourceRef="synthetic-revised"};
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { original, revised });
        processor.CaptureRecord(original.RecordAt);
        var registered = processor.RegisteredEntitlements.Single();
        Equal(1, registered.Revision, "登记时只采用当时可见版本");
        Equal(100m, registered.RegisteredQuantity, "登记权益保存实际持仓");
        processor.Advance(new DateTimeOffset(Utc(Next, 9, 30)));
        var current = processor.RegisteredEntitlements.Single();
        Equal(2, current.Revision, "登记后除权前修订进入当前权益版本");
        Equal(Symbol, current.Symbol, "权益账簿保留已解析证券身份");
        Equal(100m, current.RegisteredQuantity, "修订不改变已登记数量");
        Equal(0m, current.CashEntitlement, "未除权时不提前生成现金应收账簿");
        Equal(0m, current.BonusQuantity, "现金权益不生成送转数量");
        Equal(false, current.ExApplied, "账簿读取不推进除权");
        Equal(1, registered.Revision, "已读取的登记快照保持原版本");
        Equal(1, processor.Transitions.Count, "账簿读取不追加金融转移");
        var startAt = new DateTimeOffset(Utc(Next, 9, 30));
        var rescheduled = original with { Revision = 2, RecordAt = original.RecordAt.AddMinutes(-15),
            AvailableAt = original.AvailableAt.AddHours(1) };
        var history = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { original, rescheduled });
        history.SeedInitialEmptyPortfolio(startAt);
        history.AdvanceBeforeTrading(startAt);
        Equal(2, history.RegisteredEntitlements.Single().Revision, "窗口前登记保留登记时已公布的改期版本");
        foreach (var beforeRecord in new[] { false, true })
        foreach (var reverse in new[] { false, true })
        {
            var update = revised with {AvailableAt = new DateTimeOffset(beforeRecord ? Utc(Day, 14) : Utc(Next, 9))};
            var versions = reverse ? new[] { update, original } : new[] { original, update };
            var seeded = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, versions);
            seeded.SeedInitialEmptyPortfolio(startAt);
            var initial = seeded.RegisteredEntitlements.Single();
            Equal(beforeRecord ? 2 : 1, initial.Revision, "空仓登记使用登记时可见版本，输入顺序不影响选择");
            Equal(0m, initial.RegisteredQuantity, "窗口前登记不继承现有持仓");
            Equal(1, seeded.Transitions.Count, "多版本行动只产生一次初始登记");
            Equal(original.RecordAt, seeded.Transitions.Single().At, "初始登记保存真实登记时点");
            seeded.AdvanceBeforeTrading(startAt);
            Equal(2, seeded.RegisteredEntitlements.Single().Revision, "启动后按可见时间采用登记后的修订");
            Equal(0m, seeded.RegisteredEntitlements.Single().CashEntitlement, "初始空仓不产生历史现金权益");
            Equal(100m, fixture.Security.Holdings.Quantity, "初始权益登记不修改实际持仓");
        }
        foreach (var reverse in new[] { false, true })
        {
            var unavailable = original with {AvailableAt=new DateTimeOffset(Utc(Next, 8))};
            var versions = reverse ? new[] { revised, unavailable } : new[] { unavailable, revised };
            var rejected = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, versions);
            Throws<ArgumentException>(() => rejected.SeedInitialEmptyPortfolio(startAt), "登记时没有可见版本时不能用启动时版本补记");
            Equal(0, rejected.Transitions.Count, "缺登记时版本不生成虚构登记");
        }
    }

    private static CorporateActionEvent BonusAction() => new() {
        ActionId="ordinary-bonus", Revision=1, Kind="stock_dividend", Symbol=Symbol.Value,
        AvailableAt=new DateTimeOffset(Utc(Day, 9)), RecordAt=new DateTimeOffset(Utc(Day, 15)),
        ExAt=new DateTimeOffset(Utc(Next, 9, 30)), SharesArrivalAt=new DateTimeOffset(Utc(Next, 12)),
        SharesSellableAt=new DateTimeOffset(Utc(Next, 13)), RatioNumerator=14, RatioDenominator=10,
        SharesArrivalDate="2024-01-09", SourceRef="synthetic-ordinary-bonus"
    };

    private static void SetPreviousClose(Fixture fixture, DateOnly day, decimal price, decimal quantity)
    {
        fixture.Security.Holdings.SetHoldings(price, quantity);
        fixture.Set(new TradeBar(day.ToDateTime(new TimeOnly(14, 59)), Symbol,
            price, price, price, price, 10000, TimeSpan.FromMinutes(1)));
    }

    private static void ShareDateContracts()
    {
        var action = BonusAction();
        var early = action with {SharesArrivalAt=action.RecordAt, SharesArrivalDate="2024-01-08"};
        early.Validate();
        Equal(early.ExAt, early.SharesCreditAt!.Value, "登记日到账的股份在除权时才计入持仓");
        var unknown = action with {SharesArrivalAt=null, SharesArrivalDate=null, ShareSettlementPolicy="sellable_date_receivable"};
        var decoded = CorporateActionJson.Parse(JsonSerializer.Serialize(new[] { unknown }, CorporateActionJson.Options)).Single();
        Equal<DateTimeOffset?>(null, decoded.SharesArrivalAt, "缺失实际到账时点在JSON往返后仍为空");
        Equal<string?>(null, decoded.SharesArrivalDate, "缺失原始到账日期不以可卖日补写");
        Equal(unknown.SharesSellableAt, decoded.SharesCreditAt, "应收结转绑定真实可卖日");
        Throws<ArgumentException>(() => (unknown with {ShareSettlementPolicy="actual_arrival"}).Validate(), "实际到账合同拒绝空到账");
        Throws<ArgumentException>(() => (early with {Kind="split"}).Validate(), "拆并股不放宽到除权前到账");
        Throws<ArgumentException>(() => (unknown with {Kind="split"}).Validate(), "拆并股不采用未知到账的应收结转");
        Throws<ArgumentException>(() => (action with {ShareSettlementPolicy="sellable_date_receivable"}).Validate(), "已知到账不得改为缺失日期模型");
        Throws<ArgumentException>(() => (early with {SharesArrivalAt=early.RecordAt.AddMinutes(-1)}).Validate(), "到账不能早于实际登记");
        Throws<ArgumentException>(() => (early with {SharesSellableAt=early.ExAt.AddMinutes(-1)}).Validate(), "除权前不能开放新增股交易");
        Throws<ArgumentException>(() => (action with {SharesSellableAt=action.SharesArrivalAt!.Value.AddMinutes(-1)}).Validate(), "真实到账前不能开放交易");
        Throws<ArgumentException>(() => (action with {SharesArrivalDate="2024-01-08"}).Validate(), "原始日期必须与上海日频边界一致");
    }

    private static void EarlyShareArrival()
    {
        var recordDay = new DateOnly(2023, 4, 27);
        var exDay = new DateOnly(2023, 4, 28);
        var action = BonusAction() with {ActionId="263480:transfer", Symbol="002871.XSHE",
            AvailableAt=new DateTimeOffset(Utc(new DateOnly(2023, 4, 20), 9, 30)),
            RecordAt=new DateTimeOffset(Utc(recordDay, 15)), SharesArrivalAt=new DateTimeOffset(Utc(recordDay, 15)),
            SharesArrivalDate="2023-04-27", ExAt=new DateTimeOffset(Utc(exDay, 9, 30)),
            SharesSellableAt=new DateTimeOffset(Utc(exDay, 9, 30)), RatioNumerator=13, RatioDenominator=10};
        var fixture = new Fixture();
        SetPreviousClose(fixture, recordDay, 13m, 1000m);
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] {action});
        processor.Advance(action.RecordAt.AddMinutes(-1));
        fixture.Security.Holdings.SetHoldings(13m, 1200m);
        fixture.Security.Holdings.SetHoldings(13m, 1100m);
        fixture.Portfolio.InvalidateTotalPortfolioValue();
        var before = fixture.Portfolio.TotalPortfolioValue;
        processor.CaptureRecord(action.RecordAt);
        Equal(1100m, processor.RegisteredQuantity(action.ActionId), "登记采用当日买卖后的真实收盘数量");
        Equal(true, processor.RegisteredEntitlements.Single().SharesArrived, "登记同日到账事实已确认");
        Equal(false, processor.RegisteredEntitlements.Single().SharesCredited, "除权前未把早到账股份计入持仓");
        Equal(Symbol, processor.UnsettledSymbols.Single(), "登记到除权之间仍需保留证券");
        Equal(1100m, fixture.Security.Holdings.Quantity, "除权前保持原股数");
        Equal(before, processor.GetValuation().TotalEquity, "早到账不让除权前净值虚增");
        Equal(0, processor.GetShareEntitlements(action.RecordAt).Count, "除权前不交付可计价应收");
        processor.Advance(action.ExAt);
        Equal(1430m, fixture.Security.Holdings.Quantity, "002871日期形状在除权日正确计入三成转增");
        Equal(10m, fixture.Security.Price, "股份入账与除权后价格一致");
        Equal(before, processor.GetValuation().TotalEquity, "除权与股份入账保持净值守恒");
        Equal(true, processor.RegisteredEntitlements.Single().SharesSellable, "真实上市日解除新增股锁定");
        Equal(0, processor.UnsettledSymbols.Count(), "解锁后可以按持仓和委托决定是否继续订阅");
        var transitions = processor.Transitions.Count;
        processor.Advance(action.ExAt); processor.CaptureRecord(action.ExAt);
        Equal(transitions, processor.Transitions.Count, "重复回调不重复发股或登记");
        Equal(330m, processor.Transitions.Sum(x => x.ShareDelta), "真实到账与持仓计入分开且数量只增加一次");

        var seededFixture = new Fixture(); SetPreviousClose(seededFixture, recordDay, 13m, 1100m);
        var seeded = new CorporateActionProcessor(seededFixture.Portfolio, _ => Symbol, new[] {action});
        seeded.SeedEntitlement(new InitialEntitlement(action.ActionId, 1, 1100m, action.RecordAt, "record-evidence"), action.ExAt);
        seeded.Advance(action.ExAt); seeded.Advance(action.ExAt);
        Equal(1430m, seededFixture.Security.Holdings.Quantity, "窗口前登记证据接续与重复推进不重复发股");
        Equal(before, seeded.GetValuation().TotalEquity, "初始登记证据接续保留相同经济权益");
    }

    private static void ZeroShareEntitlementNeedsNoSubscription()
    {
        var action = BonusAction() with {Symbol="999999.XSHE", SharesArrivalAt=null,
            SharesArrivalDate=null, ShareSettlementPolicy="sellable_date_receivable"};
        var fixture = new Fixture();
        var unsubscribed = new Symbol(SecurityIdentifier.GenerateEquity("999999", Market.USA, mapSymbol: false),
            "999999");
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => unsubscribed, new[] {action});
        var before = fixture.Portfolio.TotalPortfolioValue;
        processor.CaptureRecord(action.RecordAt);
        processor.Advance(action.ExAt);
        var entitlement = processor.RegisteredEntitlements.Single();
        Equal(0m, entitlement.RegisteredQuantity, "未持有证券仍保存零登记证据");
        Equal(0m, entitlement.BonusQuantity, "零登记不产生股份权益");
        Equal(false, fixture.Portfolio.Securities.ContainsKey(unsubscribed), "零权益不需要创建证券订阅");
        Equal(0m, processor.GetValuation().PendingBonusValue, "未订阅证券的零股份权益估值为零");
        Equal(0, processor.GetShareEntitlements(action.ExAt).Count, "零股份不出现在应收账户视图");
        Equal(before, processor.GetValuation().TotalEquity, "零股份权益不改变账户价值");
        processor.Advance(action.SharesSellableAt!.Value);
        Equal(true, processor.RegisteredEntitlements.Single().SharesSellable, "零权益可随既有流程结束");
        Equal(before, processor.GetValuation().TotalEquity, "零权益结束后净值保持");
    }

    private static void ShareReceivablesAndRelease()
    {
        var action = BonusAction() with {SharesArrivalAt=null, SharesArrivalDate=null, ShareSettlementPolicy="sellable_date_receivable"};
        CorporateActionProcessor? processor = null;
        var fixture = new Fixture(lockedBonus: symbol => processor?.LockedBonusQuantity(symbol) ?? 0);
        SetPreviousClose(fixture, Day, 14m, 1000m);
        processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] {action});
        processor.CaptureRecord(action.RecordAt); processor.Advance(action.ExAt);
        Equal(114000m, processor.GetValuation().TotalEquity, "应收股份保留除权后的净值");
        var pending = processor.GetShareEntitlements(action.ExAt).Single();
        Equal(400m, pending.PendingQuantity, "按证券交接应收数量");
        Equal(4000m, pending.PendingValue, "按证券交接应收价值");
        Equal(action.SharesSellableAt!.Value, pending.SharesSellableAt, "按证券交接真实可卖时点");
        Equal<DateTimeOffset?>(null, pending.SourceSharesArrivalAt, "按证券交接不补造到账事实");
        Equal(1000m, fixture.Models.SellableQuantity(fixture.Security, action.ExAt.UtcDateTime), "上市前只能卖原股");
        fixture.Security.Holdings.SetHoldings(0m, 0m);
        fixture.Portfolio.CashBook["CNY"].AddAmount(10000m); fixture.Portfolio.InvalidateTotalPortfolioValue();
        Equal(114000m, processor.GetValuation().TotalEquity, "卖光原股仍保留登记权益");
        Equal(Symbol, processor.ValuationSymbols.Single(), "原股卖光后仍订阅应收证券估值");
        Equal(400m, processor.GetShareEntitlements(action.ExAt).Single().PendingQuantity, "原股卖光后按证券应收不消失");
        Equal(0m, fixture.Models.SellableQuantity(fixture.Security, Utc(Next, 12)), "应收不能提前卖出");
        processor.Advance(action.SharesSellableAt.Value);
        Equal(400m, fixture.Security.Holdings.Quantity, "真实可卖日应收转持仓");
        Equal(0, processor.GetShareEntitlements(action.SharesSellableAt.Value).Count, "结转后不再交付重复应收");
        Equal(false, processor.RegisteredEntitlements.Single().SharesArrived, "经济结转不宣称真实到账");
        Equal(true, processor.RegisteredEntitlements.Single().SharesCredited, "经济结转有独立状态");
        Equal(114000m, processor.GetValuation().TotalEquity, "应收转持仓不产生第二次收益");
        Equal(400m, fixture.Models.SellableQuantity(fixture.Security, Utc(Next, 13)), "新增股份不被误记为当天买入而锁定");
        var transitions = processor.Transitions.Count; processor.Advance(action.SharesSellableAt.Value.AddHours(1));
        Equal(transitions, processor.Transitions.Count, "跨时点推进不再次结转");
        Equal(1, processor.Transitions.Count(x => x.Phase == "shares_receivable_settled"), "缺失日期只记录一次经济结转");

        CorporateActionProcessor? late = null;
        var later = new Fixture(Resolution.Minute, lockedBonus: symbol => late?.LockedBonusQuantity(symbol) ?? 0);
        SetPreviousClose(later, Day, 14m, 1000m);
        var known = BonusAction(); late = new CorporateActionProcessor(later.Portfolio, _ => Symbol, new[] {known});
        late.CaptureRecord(known.RecordAt); late.Advance(known.ExAt);
        Equal(400m, late.GetValuation().PendingBonusQuantity, "除权后才到账的已知事件继续保留应收");
        late.Advance(known.SharesArrivalAt!.Value);
        Equal(1400m, later.Security.Holdings.Quantity, "真实到账时计入股份");
        Equal(400m, late.LockedBonusQuantity(Symbol), "到账但未上市的股份锁定");
        Equal(1000m, later.Models.SellableQuantity(later.Security, Utc(Next, 12)), "到账不提前开放上市资格");
        later.Clock(12, 1);
        later.Set(new TradeBar(Next.ToDateTime(new TimeOnly(12, 0)), Symbol, 10, 10, 10, 10, 1000000, TimeSpan.FromMinutes(1)));
        var fill = later.Fill(Fixture.Order()); later.Models.OnOrderEvent(fill);
        later.Security.Holdings.SetHoldings(10m, 1400m + fill.FillQuantity);
        late.Advance(known.SharesSellableAt!.Value);
        Equal(1400m, later.Models.SellableQuantity(later.Security, Utc(Next, 13)), "上市股份可卖但当天新买股份仍受T+1约束");
    }

    private static void ShareEntitlementBoundaries()
    {
        var prior = BonusAction() with {SharesArrivalAt=null, SharesArrivalDate=null, ShareSettlementPolicy="sellable_date_receivable",
            SharesSellableAt=new DateTimeOffset(Utc(Next.AddDays(1), 9, 30))};
        var following = BonusAction() with {ActionId="following", RecordAt=new DateTimeOffset(Utc(Next, 15)),
            ExAt=new DateTimeOffset(Utc(Next.AddDays(1), 9, 30)), SharesArrivalAt=new DateTimeOffset(Utc(Next.AddDays(1), 9, 30)),
            SharesArrivalDate="2024-01-10", SharesSellableAt=new DateTimeOffset(Utc(Next.AddDays(1), 9, 30))};
        var fixture = new Fixture(); SetPreviousClose(fixture, Day, 14m, 1000m);
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] {prior, following});
        processor.CaptureRecord(prior.RecordAt); processor.Advance(prior.ExAt);
        Throws<NotSupportedException>(() => processor.CaptureRecord(following.RecordAt), "未结转应收的后续登记不能推定受益资格");
        var settledFixture = new Fixture(); SetPreviousClose(settledFixture, Day, 14m, 1000m);
        var settled = new CorporateActionProcessor(settledFixture.Portfolio, _ => Symbol, new[] {BonusAction(), following});
        settled.CaptureRecord(prior.RecordAt); settled.CaptureRecord(following.RecordAt);
        Equal(1400m, settled.RegisteredQuantity(following.ActionId), "前次已到账股份纳入后续真实登记基数");
        var fractional = new Fixture(); SetPreviousClose(fractional, Day, 14m, 101m);
        var fractions = new CorporateActionProcessor(fractional.Portfolio, _ => Symbol, new[] {prior});
        fractions.CaptureRecord(prior.RecordAt);
        Throws<NotSupportedException>(() => fractions.Advance(prior.ExAt), "零碎股份继续拒绝简单截断");

        var splitFixture = new Fixture(); SetPreviousClose(splitFixture, Day, 14m, 1000m);
        var split = BonusAction() with {Kind="split"};
        var splits = new CorporateActionProcessor(splitFixture.Portfolio, _ => Symbol, new[] {split});
        splits.CaptureRecord(split.RecordAt); splits.Advance(split.SharesArrivalAt!.Value);
        Equal(1400m, splitFixture.Security.Holdings.Quantity, "拆并股继续在实际到账时计入数量");
        Equal(400m, splits.Transitions.Single(x => x.Phase == "shares_arrived").ShareDelta, "拆并股原到账事件语义保持");
        Equal(114000m, splits.GetValuation().TotalEquity, "拆并股经济价值不变");
    }

    private static void PriceLimitRules()
    {
        Dictionary<string, object?> PriceParameters() => new()
        {
            ["price_limit_mode"] = "bounded", ["stock_board"] = "sh_main", ["listing_phase"] = "ipo",
            ["reference_price_kind"] = "issue_price", ["reference_price_units"] = 3221,
            ["price_limit_up_ratio_ppm"] = 440000, ["price_limit_down_ratio_ppm"] = 360000,
            ["high_limit_units"] = 4638, ["low_limit_units"] = 2061,
            ["price_limit_rounding"] = "half_up_to_quote_unit",
            ["reference_price_available_at"] = "2024-01-08T15:00:00+08:00"
        };
        ChinaRule Parse(Dictionary<string, object?> changes)
        {
            var parameters = JsonSerializer.Deserialize<Dictionary<string, object?>>(Rule(Next).Parameters.GetRawText())!;
            foreach (var item in changes) parameters[item.Key] = item.Value;
            using var document = JsonDocument.Parse(JsonSerializer.Serialize(new {
                instrument_id = "600000.XSHG", effective_from = "2024-01-09", effective_to = "2024-01-09",
                available_at = "2024-01-09T09:00:00+08:00", parameters
            }));
            return ChinaRule.Parse(document.RootElement);
        }
        void Reject(Action<Dictionary<string, object?>> change, string message)
        {
            var values = PriceParameters(); change(values);
            Throws<ArgumentException>(() => Parse(values), message);
        }

        var ipo = Parse(PriceParameters());
        Equal(46.38m, ipo.HighLimit!.Value, "发行价32.21元按独立上涨比例得到46.38元");
        Equal(20.61m, ipo.LowLimit!.Value, "发行价32.21元按独立下跌比例得到20.61元");
        ipo.RequireVisibleReference(Utc(Next, 9, 30));
        var symmetric = PriceParameters();
        foreach (var name in new[] { "reference_price_kind", "reference_price_units", "price_limit_up_ratio_ppm", "price_limit_down_ratio_ppm" })
            symmetric.Remove(name);
        symmetric["reference_previous_close_units"] = 1000; symmetric["price_limit_ratio_ppm"] = 200000;
        symmetric["high_limit_units"] = 1200; symmetric["low_limit_units"] = 800;
        Equal(12m, Parse(symmetric).HighLimit!.Value, "对称20%上涨规则");
        Equal(8m, Parse(symmetric).LowLimit!.Value, "对称20%下跌规则");

        var asymmetric = PriceParameters();
        asymmetric["reference_price_kind"] = "previous_close"; asymmetric["reference_price_units"] = 1000;
        asymmetric["listing_phase"] = "regular"; asymmetric["price_limit_up_ratio_ppm"] = 300000;
        asymmetric["price_limit_down_ratio_ppm"] = 100000; asymmetric["high_limit_units"] = 1300;
        asymmetric["low_limit_units"] = 900;
        Equal(13m, Parse(asymmetric).HighLimit!.Value, "前收参考价允许独立上涨比例");
        Equal(9m, Parse(asymmetric).LowLimit!.Value, "前收参考价允许独立下跌比例");
        asymmetric["price_limit_up_ratio_ppm"] = 1500000; asymmetric["high_limit_units"] = 2500;
        Equal(25m, Parse(asymmetric).HighLimit!.Value, "有限上涨比例可以超过100%");
        asymmetric["reference_price_units"] = 1005; asymmetric["price_limit_up_ratio_ppm"] = 100000;
        asymmetric["high_limit_units"] = 1106; asymmetric["low_limit_units"] = 905;
        Equal(11.06m, Parse(asymmetric).HighLimit!.Value, "半报价单位向上舍入");
        Equal(9.05m, Parse(asymmetric).LowLimit!.Value, "下限按同一半入规则舍入");

        foreach (var name in new[] { "reference_price_kind", "reference_price_units", "price_limit_up_ratio_ppm", "price_limit_down_ratio_ppm" })
            Reject(values => values.Remove(name), $"独立上下比例不能缺少{name}");
        foreach (var name in new[] { "reference_previous_close_units", "price_limit_ratio_ppm" })
        {
            Reject(values => values[name] = 1000, $"不能混入{name}");
            Reject(values => values[name] = null, $"空{name}仍属于混用");
        }
        Reject(values => values["reference_price_kind"] = "open", "不能用开盘价代替参考价");
        Reject(values => values["reference_price_units"] = 0, "参考价必须为正");
        Reject(values => values["price_limit_up_ratio_ppm"] = 0, "上涨比例必须为正");
        Reject(values => values["price_limit_down_ratio_ppm"] = -1, "下跌比例必须为正");
        Reject(values => values["price_limit_down_ratio_ppm"] = 1000000, "下跌比例不能达到100%");
        Reject(values => values["listing_phase"] = "regular", "普通交易日不能使用发行价参考");
        Reject(values => values.Remove("stock_board"), "发行价参考必须绑定股票板块");
        Reject(values => values["stock_board"] = "fund", "发行价参考不能绑定未知股票板块");
        Reject(values => values["etf_category"] = "equity", "发行价参考不能混用ETF分类");
        Reject(values => values["high_limit_units"] = 4639, "错误上限不能通过");
        Reject(values => values["low_limit_units"] = 2062, "错误下限不能通过");
        Reject(values => values["price_limit_rounding"] = "floor", "不能变更报价舍入规则");
        Reject(values => values.Remove("price_limit_rounding"), "显式比例必须声明舍入规则");
        Reject(values => values["reference_price_available_at"] = "2024-01-08T15:00:00", "参考价可见时间必须带时区");
        Reject(values => values["price_limit_mode"] = "unbounded", "不设限阶段不能携带独立上下比例");
        Reject(values => { values["price_limit_mode"] = "suspended"; values["paused"] = true;
            values["trading_status"] = "suspended"; }, "停牌阶段不能携带独立上下比例");
        var future = PriceParameters(); future["reference_price_available_at"] = "2024-01-09T10:00:00+08:00";
        Throws<InvalidOperationException>(() => Parse(future).RequireVisibleReference(Utc(Next, 9, 30)), "未来参考价不能用于当前交易");
        Equal("unbounded", Rule(Next).PriceLimitMode, "不设限规则继续有效");
        var suspended = new Dictionary<string, object?>(symmetric) {
            ["price_limit_mode"] = "suspended", ["paused"] = true, ["trading_status"] = "suspended",
            ["high_limit_units"] = 0, ["low_limit_units"] = 0
        };
        Equal("suspended", Parse(suspended).PriceLimitMode, "真实停牌允许零价格边界");
        suspended["reference_previous_close_units"] = 0;
        Throws<ArgumentException>(() => Parse(suspended), "停牌前收参考价必须为正");
        suspended["reference_previous_close_units"] = 1000; suspended["low_limit_units"] = -1;
        Throws<ArgumentException>(() => Parse(suspended), "停牌价格边界不能为负");
    }

    private static void SpotProtectionPrice()
    {
        var bounded = Rule(Next, priceTickUnits: 5, bounded: true, protectionRequired: true);
        var unbounded = Rule(Next, priceTickUnits: 5, protectionRequired: true);
        var optional = Rule(Next, priceTickUnits: 5);
        Equal<decimal?>(11m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, true, 0), "限价模式买入取涨停价");
        Equal<decimal?>(9m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, false, 0), "限价模式卖出取跌停价");
        Equal<decimal?>(10.25m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, true, 10.01m, "cage"), "买保护价向上对齐5分");
        Equal<decimal?>(9.80m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, false, 10.01m, "cage"), "卖保护价向下对齐5分");
        Equal<decimal?>(11m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, true, 10.99m, "cage"), "买保护价不超过涨停");
        Equal<decimal?>(9m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, false, 9.01m, "cage"), "卖保护价不低于跌停");
        Equal<decimal?>(null, ChinaAStockModels.CalculateMarketProtectionPrice(optional, false, 0, "required_only"), "无强制要求时返回空");
        Equal<decimal?>(null, ChinaAStockModels.CalculateMarketProtectionPrice(optional, true, 0), "无界且无强制要求时返回空");
        Equal<decimal?>(9m, ChinaAStockModels.CalculateMarketProtectionPrice(bounded, false, 0, "required_only"), "强制且有界返回涨跌停");
        Equal<decimal?>(10.25m, ChinaAStockModels.CalculateMarketProtectionPrice(unbounded, true, 10.01m), "无界但强制时用价格笼子");
        Equal<decimal?>(9.80m, ChinaAStockModels.CalculateMarketProtectionPrice(unbounded, false, 10.01m, "required_only"), "无界强制卖出按笼子向下对齐");
        Equal<decimal?>(0.05m, ChinaAStockModels.CalculateMarketProtectionPrice(unbounded, false, 0.01m, "cage"), "保护价至少为一个格点");
        Throws<ArgumentException>(() => ChinaAStockModels.CalculateMarketProtectionPrice(bounded, false, 10, "unknown"), "拒绝未知保护价模式");
        Throws<ArgumentOutOfRangeException>(() => ChinaAStockModels.CalculateMarketProtectionPrice(bounded, true, 10, "cage", 0), "拒绝零基点");
        Throws<ArgumentOutOfRangeException>(() => ChinaAStockModels.CalculateMarketProtectionPrice(unbounded, true, 10, cageBps: 10000), "拒绝10000基点");
        Throws<ArgumentOutOfRangeException>(() => ChinaAStockModels.CalculateMarketProtectionPrice(unbounded, true, 0), "使用笼子时要求正报价");
        var offGrid = Rule(Next, priceTickUnits: 7, bounded: true);
        Throws<InvalidOperationException>(() => ChinaAStockModels.CalculateMarketProtectionPrice(offGrid, true, 10),
            "限价模式拒绝不在格点上的涨停值");
        Equal<decimal?>(10.99m, ChinaAStockModels.CalculateMarketProtectionPrice(offGrid, true, 10.99m, "cage"),
            "价格笼子裁剪到上下限内的合法格点");
        foreach (var rule in new[] { bounded, unbounded })
        {
            var fixture = new Fixture(Resolution.Minute, rules: new[] { rule });
            fixture.Security.Holdings.SetHoldings(10m, 100m);
            foreach (var mode in new[] { "price_limits", "cage", "required_only" })
            foreach (var isBuy in new[] { true, false })
            {
                var protection = ChinaAStockModels.CalculateMarketProtectionPrice(rule, isBuy, 10.01m, mode);
                var order = Fixture.Order(isBuy ? 100 : -100, protection: protection);
                Equal<string?>(null, fixture.Models.Validate(fixture.Security, order, Utc(Next, 9, 31)), "计算出的保护价通过原生校验");
            }
        }
    }

    private static OrderEvent SpotCandidate(Fixture fixture, Order order, int minute, decimal price, decimal volume)
    {
        fixture.Clock(9, minute);
        fixture.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, minute - 1)), Symbol, price, price, price,
            price, volume, TimeSpan.FromMinutes(1)));
        var fill = new OrderEvent(order, Utc(Next, 9, minute), QuantConnect.Orders.Fees.OrderFee.Zero)
            { FillQuantity = order.Quantity, FillPrice = price };
        return fixture.Models.Apply(fixture.Security, order, fill);
    }

    private static void SpotBlockingReasons()
    {
        var fixture = new Fixture(Resolution.Minute);
        var order = Fixture.Order(protection: 10m);
        typeof(Order).GetProperty(nameof(Order.Time))!.SetValue(order, Utc(Next, 9, 31));
        Equal(0m, SpotCandidate(fixture, order, 31, 11, 100_000_000).FillQuantity, "下单前开始的分钟不可成交");
        Equal<string?>(null, fixture.Models.LastBlockingReason(order.Id), "时序等待不记拦截");
        Equal(0m, SpotCandidate(fixture, order, 32, 11, 100_000_000).FillQuantity, "保护价拦截");
        const string protection = "原生候选成交价超出市价保护价";
        Equal(protection, fixture.Models.LastBlockingReason(order.Id), "有资格撮合的拦截原因保存");
        fixture.Clock(9, 33);
        var stale = new OrderEvent(order, Utc(Next, 9, 33), QuantConnect.Orders.Fees.OrderFee.Zero)
            { FillQuantity = 100, FillPrice = 11 };
        fixture.Models.Apply(fixture.Security, order, stale);
        Equal(protection, fixture.Models.LastBlockingReason(order.Id), "没有新完整分钟时保留真实拦截");
        var filled = SpotCandidate(fixture, order, 34, 9.9m, 100_000_000);
        Equal(100m, filled.FillQuantity, "后续可成交");
        fixture.Models.OnOrderEvent(filled);
        Equal<string?>(null, fixture.Models.LastBlockingReason(order.Id), "完全成交清除拦截原因");

        var limited = new Fixture(Resolution.Minute, rules: new[] { Rule(Next, bounded: true) });
        limited.Security.Holdings.SetHoldings(10m, 100m);
        var sell = Fixture.Order(-100);
        SpotCandidate(limited, sell, 31, 9, 100_000_000);
        Equal("跌停卖出受限", limited.Models.LastBlockingReason(sell.Id), "保留跌停卖出拦截");
        var paused = new Fixture(Resolution.Minute, paused: true);
        SpotCandidate(paused, order, 32, 9, 100_000_000);
        Equal("当时处于停牌状态", paused.Models.LastBlockingReason(order.Id), "保留停牌拦截");
        var volume = new Fixture(Resolution.Minute);
        SpotCandidate(volume, order, 32, 9, 0);
        Equal("当前已完成分钟没有成交量", volume.Models.LastBlockingReason(order.Id), "保留无量拦截");
        SpotCandidate(volume, order, 33, 9, 1);
        Equal("当前分钟剩余容量或订单余量不足最低量；等待后续分钟或DAY撤单",
            volume.Models.LastBlockingReason(order.Id), "容量不足更新实际拦截原因");
    }

    private static void BudgetRemainder()
    {
        var zero = new Fixture(Resolution.Minute);
        var insufficient = Fixture.Order(200, budget: 500);
        SpotCandidate(zero, insufficient, 31, 10, 100_000_000);
        var power = new HasSufficientBuyingPowerForOrderParameters(zero.Portfolio, zero.Security, insufficient);
        Equal(false, zero.Security.BuyingPowerModel.HasSufficientBuyingPowerForOrder(power).IsSufficient, "零成交金额单仍拒绝");
        Equal(0, zero.Models.DrainBudgetRemainderCancels().Length, "零成交不登记正常结单");

        var fixture = new Fixture(Resolution.Minute);
        var order = Fixture.Order(200, budget: 2050);
        var fill = SpotCandidate(fixture, order, 31, 10, 100_000_000);
        Equal(OrderStatus.PartiallyFilled, fill.Status, "金额单先成交一手");
        Equal(100m, fill.FillQuantity, "真实成交额只消费一手");
        fixture.Models.OnOrderEvent(fill);
        Equal(false, fixture.Models.IsBudgetRemainderBelowMinimum(fixture.Security, order, Utc(Next, 9, 31)), "余额仍够一手时继续挂单");
        fixture.Clock(9, 32);
        fixture.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 31)), Symbol, 12, 12, 12, 12, 100_000_000, TimeSpan.FromMinutes(1)));
        Equal(true, fixture.Models.IsBudgetRemainderBelowMinimum(fixture.Security, order, Utc(Next, 9, 32)), "报价上升后余款不足一手");
        var remaining = fixture.Models.RemainingBudgetCny(order.Id);
        fixture.Models.QueueBudgetRemainderCancel(order);
        fixture.Models.QueueBudgetRemainderCancel(order);
        Equal(0m, SpotCandidate(fixture, order, 32, 10, 100_000_000).FillQuantity, "挂起撤单期间不重复成交");
        Equal(order.Id, fixture.Models.DrainBudgetRemainderCancels().Single(), "重复登记只产出一次撤单");
        fixture.Models.OnOrderEvent(new OrderEvent(order, Utc(Next, 9, 32), QuantConnect.Orders.Fees.OrderFee.Zero)
            { Status = OrderStatus.Canceled });
        Equal(remaining, fixture.Models.RemainingBudgetCny(order.Id), "撤单保留已确认成交及费用");
    }

    private static void EtfPrecision()
    {
        using var fundDocument = JsonDocument.Parse(JsonSerializer.Serialize(new {
            instrument_id = "510300.XSHG", effective_from = "2024-01-08", effective_to = "2024-01-09",
            available_at = "2024-01-08T09:00:00+08:00", parameters = new {
                buy_lot_units = 100, sell_remainder_allowed = true, price_scale = 3,
                high_limit_units = 1320, low_limit_units = 1080, reference_previous_close_units = 1200,
                price_limit_ratio_ppm = 100000, reference_price_available_at = "2024-01-05T15:00:00+08:00",
                settlement_days = 0, commission_ppm = 300, min_commission_units = 500, sell_tax_ppm = 0, transfer_fee_ppm = 0
            }
        }));
        var fund = ChinaRule.Parse(fundDocument.RootElement);
        Equal("bounded", fund.PriceLimitMode, "原生cn_fund涨跌停上下限合同");
        Equal(false, fund.MarketProtectionRequired, "基金规则不套股票市价保护字段");
        Equal(100m, fund.Grid(true, true).Step, "原生基金buy_lot_units数量格点");
        Equal(500m, fund.MinimumCommissionFen, "原生ETF最低佣金明确保留现金分");
        foreach (var settlement in new[] { 0, 1 })
        {
            var fixture = new Fixture(priceScale: 3, settlementDays: settlement);
            fixture.Set(new DailyOpenBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 1.237m));
            var fill = fixture.Fill(Fixture.Order());
            Equal(1.239m, fill.FillPrice, "三位价格按声明滑点和千分位格点成交");
            Equal(5.01m, fill.OrderFee.Value.Amount, "ETF费用仍以人民币分计量");
            fixture.Security.Holdings.SetHoldings(fill.FillPrice, fill.FillQuantity);
            fixture.Models.OnOrderEvent(fill);
            Equal(settlement == 0 ? 100m : 0m, fixture.Models.SellableQuantity(fixture.Security, Utc(Next, 9, 30)), "ETF结算依照当日规则");
            Equal(0.001m, fixture.Security.PriceVariationModel.GetMinimumPriceVariation(new GetMinimumPriceVariationParameters(fixture.Security, 1.237m)), "原生价格格点来自规则");
        }
        var coarse = new Fixture(priceScale: 3, settlementDays: 0, priceTickUnits: 5);
        coarse.Set(new DailyOpenBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 1.235m));
        Equal(1.240m, coarse.Fill(Fixture.Order()).FillPrice, "显式多报价单位tick用于原生成交");
    }

    private static void DailyOpen()
    {
        var fixture = new Fixture();
        var open = new DailyOpenBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10);
        fixture.Set(open);
        Equal(typeof(DailyOpenBar), open.Clone().GetType(), "同步器克隆保留内部开盘身份");
        Equal(0m, open.Volume, "内部开盘事件不携带全天量");
        Equal(open.Open, open.High, "内部开盘事件不携带全天高点");
        var fill = fixture.Fill(Fixture.Order());
        Equal(100m, fill.FillQuantity, "开盘不使用全天量或分钟参与率限制");
        Equal(10.01m, fill.FillPrice, "开盘加冻结滑点");
        Equal(5.02m, fill.OrderFee.Value.Amount, "开盘最低佣金及过户费");
        Equal(Utc(Next, 9, 30), fill.UtcTime, "成交记在次日开盘");
        var limited = new Fixture(); limited.Set(open);
        Equal(0m, limited.Fill(Fixture.Order(budget: 1000)).FillQuantity, "开盘跳空及费用超过预算不得透支");
        var protectedCase = new Fixture(); protectedCase.Set(open);
        Equal(0m, protectedCase.Fill(Fixture.Order(protection: 10)).FillQuantity, "滑点价格受保护价限制");
        var paused = new Fixture(paused: true); paused.Set(open);
        Equal(0m, paused.Fill(Fixture.Order()).FillQuantity, "开盘停牌不成交");
        var canceled = new Fixture(); canceled.Set(open); canceled.Models.BeforeDailyOpen = (_, _) => false;
        Equal(0m, canceled.Fill(Fixture.Order()).FillQuantity, "公司行动撤单后不能继续成交");
        var sameTime = Fixture.Order(); typeof(Order).GetProperty(nameof(Order.Time))!.SetValue(sameTime, Utc(Next, 9, 30));
        ((ChinaOrderProperties)sameTime.Properties).DailyOpenDecision = false;
        Equal(0m, fixture.Fill(sameTime).FillQuantity, "未声明开盘决策的日线订单等待后续开盘");
        var queuedFixture = new Fixture(); queuedFixture.Set(open);
        var queued = Fixture.Order();
        ((ChinaOrderProperties)queued.Properties).DailyOpenDecision = false;
        Equal(100m, queuedFixture.Fill(queued).FillQuantity, "早于开盘提交的日线订单可在本次开盘成交");
        Equal(true, ((ChinaOrderProperties)queued.Properties).PreserveMarketOrder, "中国日线市价请求由本地执行模型保持Market");
        var decision = new Fixture(); decision.Set(open);
        var decided = Fixture.Order();
        typeof(Order).GetProperty(nameof(Order.Time))!.SetValue(decided, Utc(Next, 9, 30));
        ((ChinaOrderProperties)decided.Properties).DailyOpenDecision = true;
        Equal(100m, decision.Fill(decided).FillQuantity, "已可见前日日线决策允许同开盘后续执行phase");
        fixture.Clock(15);
        fixture.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10, 100, 1, 50, 999999999, TimeSpan.FromHours(5.5)));
        Equal(0m, fixture.Fill(Fixture.Order()).FillQuantity, "完整日线不能回填开盘成交");
        var minute = new Fixture(Resolution.Minute); minute.Clock(9, 31);
        minute.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 10, 10, 10, 10, 10, TimeSpan.FromMinutes(1)));
        var market = new MarketOrder(Symbol, 100, Utc(Day, 15));
        Equal(0m, minute.Fill(market).FillQuantity, "一分钟继续使用已完成分钟容量");
        minute.Clock(9, 32);
        var staleFill = minute.Fill(Fixture.Order());
        Equal(0m, staleFill.FillQuantity, "仅时钟推进没有新分钟时保留委托");
        Equal(0m, staleFill.OrderFee.Value.Amount, "旧分钟不得收成交费");
    }

    private static void DelayedDailyExReference()
    {
        var fixture = new Fixture();
        fixture.Security.Holdings.SetHoldings(21m, 100m);
        var old = new TradeBar(Day.ToDateTime(new TimeOnly(9, 30)), Symbol, 21, 21, 21, 21, 1000, TimeSpan.FromHours(5.5));
        fixture.Set(old);
        var action = new CorporateActionEvent {
            ActionId="delayed-daily-cash", Revision=1, Kind="cash_dividend", Symbol=Symbol.Value,
            AvailableAt=new DateTimeOffset(Utc(Day, 9)), RecordAt=new DateTimeOffset(Utc(Day, 15)),
            ExAt=new DateTimeOffset(Utc(Next, 9, 30)), CashPayAt=new DateTimeOffset(Utc(Next, 9, 30)),
            CashPerShare=0.1m, SourceRef="synthetic-cash"
        };
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { action });
        processor.CaptureRecord(action.RecordAt);
        processor.Advance(action.ExAt);
        Equal(20.9m, fixture.Security.Price, "前置除息生成参考价");
        fixture.Set(old);
        processor.RefreshMarketReferences(action.ExAt);
        Equal(20.9m, fixture.Security.Price, "同刻交付历史日线不能覆盖除息参考");
        processor.RefreshMarketReferences(action.ExAt);
        Equal(20.9m, fixture.Security.Price, "重复刷新不重复除息");
        Equal(100010m, fixture.Portfolio.CashBook["CNY"].Amount, "刷新参考不重复发现金");
        fixture.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 22, 22, 22, 22, 0, TimeSpan.Zero));
        processor.RefreshMarketReferences(action.ExAt);
        Equal(22m, fixture.Security.Price, "当日真实开盘不做重复除息");
    }

    private static void CorporateActionClockAcrossManySessions()
    {
        var fixture = new Fixture();
        var actions = Enumerable.Range(0, 48).SelectMany(index =>
        {
            var day = Day.AddDays(index * 2);
            var record = new DateTimeOffset(Utc(day, 15));
            var ex = new DateTimeOffset(Utc(day.AddDays(1), 9, 30));
            var cash = new CorporateActionEvent {
                ActionId = $"cash-{index:D2}", Revision = 1, Kind = "cash_dividend", Symbol = Symbol.Value,
                AvailableAt = record.AddHours(-6), RecordAt = record, ExAt = ex, CashPayAt = ex.AddHours(1),
                CashPerShare = 0.05m, SourceRef = "synthetic-cash"
            };
            return new[] { cash, cash with { ActionId = $"second-{index:D2}", CashPerShare = 0.05m } };
        }).ToArray();
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, actions);
        for (var index = 0; index < actions.Length / 2; index++)
        {
            var action = actions[index * 2];
            var quantity = index % 2 == 0 ? 100m : 0m;
            fixture.Security.Holdings.SetHoldings(20m, quantity);
            var recordLocal = action.RecordAt.ToOffset(TimeSpan.FromHours(8)).DateTime;
            var old = new TradeBar(recordLocal, Symbol, 20m, 20m, 20m, 20m, 0, TimeSpan.Zero);
            fixture.Set(old);
            processor.AdvanceBeforeTrading(action.RecordAt);
            Equal(index * 6, processor.Transitions.Count, "盘前推进不得提前登记");
            processor.CompleteTimeStep(action.RecordAt);
            processor.CompleteTimeStep(action.RecordAt);
            Equal(quantity, processor.RegisteredQuantity(action.ActionId), "登记保留真实持仓和零持仓");
            processor.AdvanceBeforeTrading(action.ExAt);
            Equal(19.90m, fixture.Security.Price, "同一除权时点两笔分红合并调整参考价");
            for (var minute = 0; minute < 180; minute++)
            {
                var now = action.ExAt.AddMinutes(minute);
                processor.AdvanceBeforeTrading(now);
                processor.AdvanceBeforeTrading(now);
                processor.RefreshMarketReferences(now, new[] { Symbol });
                Equal(minute < 60 ? quantity * 0.1m : 0m,
                    processor.GetEntitlementAmounts(now).CashReceivable, "应收现金只在除权到账之间保留");
            }
            fixture.Set(old);
            processor.RefreshMarketReferences(action.ExAt.AddHours(3), new[] { Symbol });
            Equal(19.90m, fixture.Security.Price, "已派息的行动仍可恢复延迟旧行情的除权参考");
            var exLocal = action.ExAt.ToOffset(TimeSpan.FromHours(8)).DateTime;
            fixture.Set(new TradeBar(exLocal, Symbol, 21m, 21m, 21m, 21m, 0, TimeSpan.Zero));
            processor.RefreshMarketReferences(action.ExAt.AddHours(3), new[] { Symbol });
            Equal(21m, fixture.Security.Price, "实际除权日价格优先");
            Equal((index + 1) * 6, processor.Transitions.Count, "每个时点的现金生命周期只写一次");
        }
        Equal(100240m, fixture.Portfolio.CashBook["CNY"].Amount, "多次除权和零持仓事件的现金对账");
    }

    private static void FutureObservationCompletion()
    {
        var hostType = typeof(QuantWitness.Lean.Research.LeanStrategyHost);
        var host = System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(hostType);
        var flags = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
        var algorithm = new QuantConnect.Algorithm.QCAlgorithm();
        algorithm.SetDateTime(Utc(Next, 15));
        hostType.GetField("_algorithm", flags)!.SetValue(host, algorithm);
        hostType.GetField("_futureObservationEndUtc", flags)!.SetValue(host, Utc(Next.AddDays(1), 9, 30));
        try
        {
            hostType.GetMethod("FinishFutures", flags)!.Invoke(host, null);
            throw new Exception("空仓不得跳过金融观察尾点");
        }
        catch (System.Reflection.TargetInvocationException error)
        {
            Equal("期货金融观察尾点未完成，不能结束Host", error.InnerException!.Message,
                "空仓结束检查先要求完成冻结观察尾点");
        }
    }

    private static void NativeQuantityAndRecordPhases()
    {
        var fixture = new Fixture(Resolution.Minute);
        fixture.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 13, 13, 13, 13, 10000, TimeSpan.FromMinutes(1)));
        fixture.Clock(9, 31);
        var parameters = new GetMaximumOrderQuantityForTargetBuyingPowerParameters(fixture.Portfolio, fixture.Security, 0.1m, 0);
        var quantity = fixture.Security.BuyingPowerModel.GetMaximumOrderQuantityForTargetBuyingPower(parameters).Quantity;
        Equal(700m, quantity, "原生目标权重按历史100股格点向下取整");
        using var sourceRule = JsonDocument.Parse(JsonSerializer.Serialize(new {
            instrument_id = "600000.XSHG", effective_from = Next.ToString("yyyy-MM-dd"), effective_to = Next.ToString("yyyy-MM-dd"),
            available_at = new DateTimeOffset(Utc(Next, 9)).ToString("O"), parameters = Rule(Next).Parameters }));
        var ruleNode = System.Text.Json.Nodes.JsonNode.Parse(sourceRule.RootElement.GetRawText())!;
        ruleNode["parameters"]!["buy_min_quantity"] = 200;
        ruleNode["parameters"]!["buy_quantity_step"] = 1;
        using var starRule = JsonDocument.Parse(ruleNode.ToJsonString());
        var star = new Fixture(Resolution.Minute, rules: new[] { ChinaRule.Parse(starRule.RootElement) });
        star.Set(new TradeBar(Next.ToDateTime(new TimeOnly(9, 30)), Symbol, 13, 13, 13, 13, 10000, TimeSpan.FromMinutes(1)));
        star.Clock(9, 31);
        var starTarget = new GetMaximumOrderQuantityForTargetBuyingPowerParameters(star.Portfolio, star.Security, 0.1m, 0);
        var starQuantity = star.Security.BuyingPowerModel.GetMaximumOrderQuantityForTargetBuyingPower(starTarget).Quantity;
        Equal(true, starQuantity >= 200 && starQuantity % 1 == 0 && starQuantity % 100 != 0,
            "200股起报后逐股递增不强制百股格点");
        fixture.Security.Holdings.SetHoldings(13m, 150m);
        var zero = new GetMaximumOrderQuantityForTargetBuyingPowerParameters(fixture.Portfolio, fixture.Security, 0m, 0);
        Equal(-150m, fixture.Security.BuyingPowerModel.GetMaximumOrderQuantityForTargetBuyingPower(zero).Quantity,
            "原生清仓保留历史零股卖出资格");
        var buy = new MarketOrder(Symbol, 100, Utc(Next, 9, 31));
        typeof(Order).GetProperty(nameof(Order.Id))!.SetValue(buy, 90);
        var fee = fixture.Models.FeeModel.GetOrderFee(new QuantConnect.Orders.Fees.OrderFeeParameters(fixture.Security, buy));
        var bought = new OrderEvent(90, Symbol, Utc(Next, 9, 31), OrderStatus.Filled, OrderDirection.Buy, 13m, 100m, fee);
        fixture.Security.Holdings.SetHoldings(13m, 250m);
        fixture.Models.OnOrderEvent(bought);
        fixture.Models.OnOrderEvent(bought);
        Equal(150m, fixture.Models.SellableQuantity(fixture.Security, Utc(Next, 9, 31)),
            "真实订单事件更新T+1且重复通知不重复扣减");
        var sell = new MarketOrder(Symbol, -100, Utc(Next, 9, 31));
        typeof(Order).GetProperty(nameof(Order.Id))!.SetValue(sell, 91);
        Equal(false, fixture.Models.BrokerageModel.CanUpdateOrder(fixture.Security, sell,
            new UpdateOrderRequest(Utc(Next, 9, 31), 91, new UpdateOrderFields { Quantity = -200 }), out _),
            "原生Ticket数量更新不能超过当前T+1可卖量");
        Equal(true, fixture.Models.BrokerageModel.CanUpdateOrder(fixture.Security, sell,
            new UpdateOrderRequest(Utc(Next, 9, 31), 91, new UpdateOrderFields { Quantity = -150 }), out _),
            "原生Ticket更新允许完整可卖零股数量");
        var action = BonusAction();
        var processor = new CorporateActionProcessor(fixture.Portfolio, _ => Symbol, new[] { action });
        processor.AdvanceBeforeTrading(action.RecordAt);
        Equal(0, processor.RegisteredEntitlements.Count, "收盘前置阶段不登记最终持仓");
        fixture.Security.Holdings.SetHoldings(13m, 100m);
        processor.CompleteTimeStep(action.RecordAt);
        Equal(100m, processor.RegisteredQuantity(action.ActionId), "收盘成交完成后登记实际持仓");
        processor.CompleteTimeStep(action.RecordAt);
        Equal(100m, processor.RegisteredQuantity(action.ActionId), "同刻重复结束不重复登记");
    }

    private static void FrozenModelAssignment()
    {
        var fixture = new Fixture(Resolution.Minute);
        fixture.Security.FreezeResearchTradingModels();
        fixture.Security.FeeModel = fixture.Models.FeeModel;
        fixture.Security.FillModel = fixture.Models.FillModel;
        Throws<InvalidOperationException>(() => fixture.Security.SetFeeModel(new QuantConnect.Orders.Fees.ConstantFeeModel(0)),
            "冻结证券拒绝替换费用模型");
        Throws<InvalidOperationException>(() => fixture.Security.FillModel = new QuantConnect.Orders.Fills.ImmediateFillModel(),
            "冻结证券拒绝通过属性替换成交模型");
        Equal(fixture.Models.FeeModel, fixture.Security.FeeModel, "拒绝后保留原费用模型");
        Equal(fixture.Models.FillModel, fixture.Security.FillModel, "拒绝后保留原成交模型");

        var algorithm = new QuantConnect.Algorithm.QCAlgorithm();
        var before = algorithm.BrokerageModel;
        algorithm.FreezeResearchBrokerageModel();
        Throws<InvalidOperationException>(() => algorithm.SetBrokerageModel(new QuantConnect.Brokerages.DefaultBrokerageModel()),
            "冻结策略拒绝通过新券商模型跳过下单审批");
        Equal(before, algorithm.BrokerageModel, "拒绝后保留原券商模型");
    }

    public static void Main(string[] args)
    {
        Directory.CreateDirectory(args[0]);
        if (args.Length > 1) QuantConnect.Configuration.Config.Set("data-folder", Path.GetFullPath(args[1]));
        DelayedDailyExReference(); CorporateActionClockAcrossManySessions();
        FutureObservationCompletion(); NativeQuantityAndRecordPhases(); FrozenModelAssignment();
        SpotProtectionPrice(); SpotBlockingReasons(); BudgetRemainder();
        DynamicRules(); FeeEstimateSelection(); PriceLimitRules(); DailyOpen(); EtfPrecision(); IntradayStockRules(); OrderRestrictions(); DelistedZeroValuation(); EntitlementDiagnostics(); ShareDateContracts(); EarlyShareArrival(); ZeroShareEntitlementNeedsNoSubscription(); ShareReceivablesAndRelease(); ShareEntitlementBoundaries();
        Console.WriteLine(JsonSerializer.Serialize(new { assertions = _assertions, status = "passed" }));
    }
}

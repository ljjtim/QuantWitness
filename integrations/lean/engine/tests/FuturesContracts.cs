using System.Text.Json;
using QuantConnect;
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Orders;
using QuantConnect.Orders.Fees;
using QuantConnect.Securities;
using QuantConnect.Securities.Future;
using QuantConnect.Securities.Positions;
using QuantWitness.Lean.China;

internal static class FuturesContracts
{
    private static int _assertions;
    private static void Equal<T>(T expected, T actual, string name)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual)) throw new Exception($"{name}：预期{expected}，实际{actual}");
        _assertions++;
    }
    private sealed class Fixture
    {
        public readonly SecurityPortfolioManager Portfolio;
        public readonly Future Security;
        public readonly ChinaFutureModels Models;
        public readonly DateOnly Day = new(2024, 1, 3);
        public ChinaFutureHolding Holding => (ChinaFutureHolding)Security.Holdings;
        private readonly TimeKeeper _clock = new(new DateTime(2024, 1, 3, 2, 0, 0, DateTimeKind.Utc), TimeZones.Shanghai);
        private int _orderId;
        public Fixture(decimal multiplier = 10, decimal tick = 1, decimal todayFee = 1)
        {
            var securities = new SecurityManager(_clock);
            Portfolio = new SecurityPortfolioManager(securities, new SecurityTransactionManager(null!, securities), new AlgorithmSettings());
            Portfolio.SetAccountCurrency("CNY", 100000);
            if (!Market.Encode("cffex").HasValue) Market.Add("cffex", 810);
            var symbol = Symbol.CreateFuture("IF", "cffex", new DateTime(2024, 1, 19), "IF2401.CCFX");
            var hours = SecurityExchangeHours.AlwaysOpen(TimeZones.Shanghai);
            var config = new SubscriptionDataConfig(typeof(TradeBar), symbol, Resolution.Minute, TimeZones.Shanghai,
                TimeZones.Shanghai, false, false, false, dataNormalizationMode: DataNormalizationMode.Raw);
            Security = new Future(hours, config, Portfolio.CashBook["CNY"],
                new SymbolProperties("合成期货", "CNY", multiplier, tick, 1, "IF", 1), Portfolio.CashBook,
                RegisteredSecurityDataTypesProvider.Null);
            Security.SetLocalTimeKeeper(_clock.GetLocalTimeKeeper(TimeZones.Shanghai));
            var fee = new FutureFee(1, 0);
            Models = new ChinaFutureModels(Portfolio, (_, _) => new FutureRule(.1m, .1m, fee, fee, new FutureFee(todayFee, 0), tick));
            Models.InitializeSecurity(Security);
            securities.Add(symbol, Security);
            Models.InstallGroups();
            Holding.AdvanceTradingDate(Day);
            Mark(100);
        }
        public void Mark(decimal price)
        {
            Security.SetMarketPrice(new TradeBar(Security.LocalTime.AddMinutes(-1), Security.Symbol,
                price, price, price, price, 100, TimeSpan.FromMinutes(1)));
            Portfolio.InvalidateTotalPortfolioValue();
        }
        public Order Order(decimal signed, string effect) => MakeOrder(signed, effect);
        public void AdvanceMinute(decimal price, decimal volume = 100)
        {
            _clock.SetUtcDateTime(_clock.UtcTime.AddMinutes(1));
            Security.SetMarketPrice(new TradeBar(Security.LocalTime.AddMinutes(-1), Security.Symbol,
                price, price, price, price, volume, TimeSpan.FromMinutes(1)));
            Portfolio.InvalidateTotalPortfolioValue();
        }
        public void AdvanceClockWithoutBar() => _clock.SetUtcDateTime(_clock.UtcTime.AddMinutes(1));
        public void Commit(OrderEvent fill)
        {
            Portfolio.ProcessFills(new List<OrderEvent> { fill });
            Models.OnOrderEvent(fill);
        }
        private MarketOrder MakeOrder(decimal signed, string effect)
        {
            var order = new MarketOrder(Security.Symbol, signed, _clock.UtcTime,
                properties: new ChinaFutureOrderProperties { PositionEffect = effect, TimeInForce = TimeInForce.Day });
            typeof(QuantConnect.Orders.Order).GetProperty(nameof(QuantConnect.Orders.Order.Id))!.SetValue(order, ++_orderId);
            Models.Register(order);
            return order;
        }
        public void Fill(decimal signed, string effect, decimal price)
        {
            Mark(price);
            var order = MakeOrder(signed, effect);
            Equal(true, Security.BuyingPowerModel.HasSufficientBuyingPowerForOrder(
                new HasSufficientBuyingPowerForOrderParameters(Portfolio, Security, order)).IsSufficient, "原生购买力准入");
            var fill = new OrderEvent(order, _clock.UtcTime,
                new OrderFee(new CashAmount(Models.QuoteFee(Security, order, price, signed), "CNY")))
            { FillPrice = price, FillQuantity = signed, Status = OrderStatus.Filled };
            Portfolio.ProcessFills(new List<OrderEvent> { fill });
        }
        public void Settle(decimal price)
        {
            Models.Settle(Security, Day, price, _clock.UtcTime, _clock.UtcTime);
        }
    }
    private static void GrossPositions()
    {
        var f = new Fixture();
        f.Fill(1, "open", 100);
        f.Fill(-1, "open", 110);
        f.Mark(105);
        Equal(0m, f.Holding.Quantity, "净仓为零");
        Equal(2m, f.Holding.GrossQuantity, "双向毛仓");
        Equal(true, f.Holding.Invested, "双向仍持仓");
        Equal(99998m, f.Portfolio.CashBook["CNY"].Amount, "实际费用仅扣一次");
        Equal(100m, f.Holding.UnsettledProfit, "双向未结算盈亏");
        Equal(100098m, f.Portfolio.TotalPortfolioValue, "原生组合净值包含净仓零合约");
        Equal(210m, f.Portfolio.TotalMarginUsed, "原生分组保证金使用双向毛仓");
        Equal(99888m, f.Portfolio.MarginRemaining, "共享资金");
        f.Models.InstallGroups();
        Equal(210m, f.Portfolio.TotalMarginUsed, "重新安装分组仍保留毛保证金");
        var order = f.Order(1000, "open");
        var group = f.Portfolio.Positions.GetOrCreateDefaultGroup(f.Security);
        var check = group.BuyingPowerModel.HasSufficientBuyingPowerForOrder(
            new HasSufficientPositionGroupBuyingPowerForOrderParameters(f.Portfolio, group, new List<Order> { order }));
        Equal(false, check.IsSufficient, "原生分组拒绝资金不足开仓");
        f.Settle(108);
        Equal(100098m, f.Portfolio.CashBook["CNY"].Amount, "真实结算价盈亏划转");
        Equal(0m, f.Holding.UnsettledProfit, "结算后基价更新");
        Equal(216m, f.Portfolio.TotalMarginUsed, "结算标记下毛保证金");
        f.Holding.AdvanceTradingDate(f.Day.AddDays(1));
        f.Fill(1, "close_yesterday", 107);
        Equal(100107m, f.Portfolio.CashBook["CNY"].Amount, "平昨不重复结算");
        Equal(-10m, f.Holding.UnsettledProfit, "剩余多头盈亏");
        Equal(100097m, f.Portfolio.TotalPortfolioValue, "部分平仓后组合权益");
        Equal(107m, f.Portfolio.TotalMarginUsed, "剩余多头保证金");
        Equal(1m, f.Holding.QuantityFor("long", "yesterday"), "昨仓保留");
    }
    private static void SubscriptionInitialization()
    {
        var f = new Fixture();
        f.Fill(2, "open", 100);
        var holding = f.Holding;
        var callbacks = 0;
        f.Models.SecurityInitialized = _ => callbacks++;
        f.Models.InitializeSecurity(f.Security);
        Equal(true, ReferenceEquals(holding, f.Security.Holdings), "重复证券初始化保留四桶对象");
        Equal(2m, f.Holding.QuantityFor("long", "today"), "重复证券初始化保留持仓");
        Equal(0, callbacks, "已装配证券不重复推进交易日");
        var empty = new Fixture();
        var fee = new FutureFee(1, 0);
        var late = new ChinaFutureModels(empty.Portfolio, (_, _) => new FutureRule(.1m, .1m, fee, fee, fee, 1));
        late.SecurityInitialized = security => ((ChinaFutureHolding)security.Holdings).AdvanceTradingDate(f.Day.AddDays(1));
        late.InitializeSecurity(empty.Security);
        Equal<DateOnly?>(f.Day.AddDays(1), ((ChinaFutureHolding)empty.Security.Holdings).TradingDate,
            "晚加入合约按当前会话装配交易日");
    }

    private static void SettlementPrice()
    {
        var f = new Fixture();
        f.Fill(2, "open", 100);
        f.Mark(105);
        Equal(100098m, f.Portfolio.TotalPortfolioValue, "收盘标记权益");
        f.Settle(108);
        Equal(100158m, f.Portfolio.TotalPortfolioValue, "正式结算价不同于Close");
        Equal(100158m, f.Portfolio.CashBook["CNY"].Amount, "结算现金");
    }
    private static void ReservationsAndCapacity()
    {
        var f = new Fixture();
        var buy = f.Order(3, "open");
        Equal<string?>(null, f.Models.Reserve(f.Security, buy), "开仓预占");
        Equal(303m, f.Models.Frozen, "保证金与费用一起冻结");
        var competing = f.Order(988, "open");
        Equal(false, f.Models.Reserve(f.Security, competing) == null, "其他挂单不能重复使用资金");
        f.AdvanceMinute(100, 2);
        var first = f.Models.Candidate(f.Security, buy);
        Equal(2m, first.FillQuantity, "分钟容量约束部分成交");
        f.Commit(first);
        Equal(101m, f.Models.Frozen, "仅释放已成交份额冻结");
        Equal(200m, f.Portfolio.TotalMarginUsed, "仅实际成交转入持仓保证金");
        Equal(0m, f.Models.Candidate(f.Security, buy).FillQuantity, "同分钟容量不重复使用");
        f.Models.OnOrderEvent(new OrderEvent(buy, DateTime.UtcNow, OrderFee.Zero) { Status = OrderStatus.Canceled });
        Equal(0m, f.Models.Frozen, "撤单确认释放余量");
        var close = f.Order(-2, "close_today");
        Equal<string?>(null, f.Models.Reserve(f.Security, close), "平今预占");
        Equal(false, f.Models.Reserve(f.Security, f.Order(-1, "close")) == null, "可平仓位不能重复预占");
        f.Models.OnOrderEvent(new OrderEvent(close, DateTime.UtcNow, OrderFee.Zero) { Status = OrderStatus.Canceled });
        Equal<string?>(null, f.Models.Reserve(f.Security, f.Order(-1, "close")), "撤单释放可平桶");
    }
    private static void IocAndCausality()
    {
        var f = new Fixture();
        var buy = f.Order(3, "open");
        ((ChinaFutureOrderProperties)buy.Properties).Duration = "IOC";
        Equal<string?>(null, f.Models.Reserve(f.Security, buy), "IOC开仓预占");
        Equal(0m, f.Models.Candidate(f.Security, buy).FillQuantity, "已完成分钟不能承接新单");
        f.AdvanceMinute(100, 1);
        var first = f.Models.Candidate(f.Security, buy);
        Equal(1m, first.FillQuantity, "IOC首次机会部分成交");
        f.Commit(first);
        f.AdvanceMinute(100, 10);
        Equal(0m, f.Models.Candidate(f.Security, buy).FillQuantity, "IOC余量不能参加后续机会");
        Equal(202m, f.Models.Frozen, "撤单确认前仍冻结IOC余量");
        f.Models.OnOrderEvent(new OrderEvent(buy, DateTime.UtcNow, OrderFee.Zero) { Status = OrderStatus.Canceled });
        Equal(0m, f.Models.Frozen, "IOC撤销确认释放");
    }
    private static void SplitCloseAndPrecision()
    {
        var f = new Fixture(todayFee: 5);
        f.Fill(2, "open", 100);
        f.Settle(108);
        f.Holding.AdvanceTradingDate(f.Day.AddDays(1));
        f.Fill(1, "open", 110);
        IReadOnlyList<FutureFillLeg> actual = Array.Empty<FutureFillLeg>();
        f.Models.FillCommitted += (_, _, legs) => actual = legs;
        f.Fill(-3, "close", 112);
        Equal(2, actual.Count, "普通平仓拆成两个真实桶腿");
        Equal("yesterday", actual[0].Bucket, "昨仓优先");
        Equal(2m, actual[0].Fee, "两手平昨手续费");
        Equal(5m, actual[1].Fee, "一手差异平今手续费");
        Equal(100250m, f.Portfolio.CashBook["CNY"].Amount, "分桶费用与结算后平仓现金手算");
        Equal(0m, f.Holding.GrossQuantity, "完整平仓不反手");
        Equal(false, f.Models.Reserve(f.Security, f.Order(-1, "close_today")) == null, "空桶平今拒绝");
        var precise = new Fixture(multiplier: 300, tick: .2m);
        precise.Fill(1, "open", 3200.2m);
        precise.Mark(3200.4m);
        Equal(100059m, precise.Portfolio.TotalPortfolioValue, "小数格点及乘数精确估值");
        precise.Settle(3200.6m);
        Equal(100119m, precise.Portfolio.CashBook["CNY"].Amount, "小数格点精确结算");
    }
    private static void ProtectionAndAffordableLots()
    {
        var f = new Fixture();
        f.Portfolio.CashBook["CNY"].SetAmount(302);
        f.Portfolio.InvalidateTotalPortfolioValue();
        Equal(2m, f.Models.AffordableOpeningQuantity(f.Security, 3, 0, DateTime.UtcNow), "缩量保留整数手并计手续费");
        Equal(-2m, f.Models.AffordableOpeningQuantity(f.Security, -3, 0, DateTime.UtcNow), "空头缩量保留方向");
        var buy = f.Order(2, "open");
        ((ChinaFutureOrderProperties)buy.Properties).ProtectionPrice = 100;
        Equal<string?>(null, f.Models.Reserve(f.Security, buy), "保护价开仓正常预占");
        Equal(0m, f.Models.AffordableOpeningQuantity(f.Security, 1, 0, DateTime.UtcNow), "缩量扣除其他委托预占");
        f.AdvanceMinute(101);
        Equal(0m, f.Models.Candidate(f.Security, buy).FillQuantity, "买入不能穿过保护价");
        f.AdvanceMinute(100);
        var fill = f.Models.Candidate(f.Security, buy);
        Equal(2m, fill.FillQuantity, "保护价边界允许成交");
        f.Commit(fill);
        var sell = f.Order(-2, "close_today");
        ((ChinaFutureOrderProperties)sell.Properties).ProtectionPrice = 100;
        Equal<string?>(null, f.Models.Reserve(f.Security, sell), "平仓同样保留保护价");
        f.AdvanceMinute(99);
        Equal(0m, f.Models.Candidate(f.Security, sell).FillQuantity, "卖出不能穿过保护价");
        f.AdvanceMinute(100);
        Equal(-2m, f.Models.Candidate(f.Security, sell).FillQuantity, "卖出保护价边界允许成交");
    }

    private static void RiskCapacityDoesNotConsumeReservations()
    {
        var f = new Fixture();
        f.Fill(5, "open", 100);
        f.AdvanceMinute(100, 2);
        Equal(2m, f.Models.RiskCloseCapacity(f.Security, -5), "风险容量读取已完成分钟");
        Equal(2m, f.Models.RiskCloseCapacity(f.Security, -5), "重复查询不消费容量");
        var close = f.Order(-5, "close_today");
        ((ChinaFutureOrderProperties)close.Properties).RiskOrder = true;
        Equal<string?>(null, f.Models.Reserve(f.Security, close), "风险单预占完整平仓量");
        Equal(5m, f.Models.ReservedClose(f.Security.Symbol, "long", "today"), "预占不能重复使用");
        f.AdvanceMinute(100, 2);
        var partial = f.Models.Candidate(f.Security, close);
        f.Commit(partial);
        Equal(-2m, partial.FillQuantity, "风险单受实际容量限制");
        Equal(3m, f.Models.ReservedClose(f.Security.Symbol, "long", "today"), "部分成交只释放对应预占");
        Equal(0m, f.Models.RiskCloseCapacity(f.Security, -3), "同根容量已消费");
        f.Models.OnOrderEvent(new OrderEvent(close, DateTime.UtcNow, OrderFee.Zero) { Status = OrderStatus.Canceled });
        Equal(0m, f.Models.ReservedClose(f.Security.Symbol, "long", "today"), "撤销受阻单释放剩余平仓预占");
        f.AdvanceMinute(100, 0);
        Equal(0m, f.Models.RiskCloseCapacity(f.Security, -3), "零量不得认定为可成交风险机会");
        f.AdvanceClockWithoutBar();
        Equal<decimal?>(null, f.Models.RiskCloseCapacity(f.Security, -3), "尚无本次行情不等于零容量受阻");
    }

    public static void Main(string[] args)
    {
        if (args.Length != 1) throw new ArgumentException("必须提供固定 LEAN Data 目录");
        QuantConnect.Configuration.Config.Set("data-folder", Path.GetFullPath(args[0]));
        SubscriptionInitialization(); GrossPositions(); SettlementPrice(); ReservationsAndCapacity(); IocAndCausality(); SplitCloseAndPrecision(); ProtectionAndAffordableLots(); RiskCapacityDoesNotConsumeReservations();
        Console.WriteLine(JsonSerializer.Serialize(new { assertions = _assertions, status = "passed" }));
    }
}

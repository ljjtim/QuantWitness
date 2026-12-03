using System.Globalization;
using System.Text.Json;
using ParquetSharp;
using QuantWitness.Lean.China;
using QuantWitness.LeanInput;

internal static class FrozenSpotRuleContracts
{
    private const string Code = "000001.XSHE";
    private const string MissingCode = "000002.XSHE";
    private static readonly DateOnly First = new(2024, 1, 8);
    private static readonly DateOnly Second = First.AddDays(1);
    private static readonly DateOnly Third = Second.AddDays(1);
    private static readonly string[] Kinds =
        { "instrument_lifecycle", "lot_size", "price_limit", "settlement", "suspension", "trading_fee" };

    private sealed record Row(string Kind, long Revision, DateOnly From, DateOnly To,
        DateTimeOffset? Visible, long Template, string Reason = null);

    public static void Verify(string root)
    {
        VerifyDailyOverrides(root);
        var fixedRules = Kinds.Select((kind, index) =>
            new Row(kind, 1, First, Second, Time(First, 9), index)).ToArray();
        var intraday = new Row("trading_fee", 2, First, Second, Time(Second, 10), 6);
        var finalMinute = new Row("trading_fee", 3, First, Second, Time(Second, 14), 7);
        var source = Create(root, "frozen-spot", fixedRules.Concat(new[] { intraday, finalMinute }).ToArray());
        var second = source.ReadInstrument(Code, Second, Window(Second, 10, 14));
        if (second.Length != 2 || second[0].CommissionPpm != 900 || second[1].CommissionPpm != 1100
            || second[0].ValidFrom != Time(Second, 10) || second[0].ValidTo != Time(Second, 14)
            || second[1].ValidTo != Time(Second, 14).AddTicks(10))
            throw new Exception("冻结规则须按消费窗口内的可见变化切分并包含结束时点");
        if (second[0].Number("precision_probe") != 9007199254740993m)
            throw new Exception("冻结规则的参数合成丢失整数精度");
        if (source.ReadInstrument(Code, Third, Window(Third)).Length != 0)
            throw new Exception("无有效区间的日期不应补造规则");

        var reads = new List<(DateOnly, string)>();
        var book = new ChinaRuleBook(new[] { First, Second, Third }, _ => { },
            (day, code) =>
            {
                reads.Add((day, code));
                return source.ReadInstrument(code, day, Window(day));
            });
        book.AdvanceTime(Time(First, 9).UtcDateTime);
        if (reads.Count != 0 || !source.Covers(Code, First) || source.Covers(MissingCode, First))
            throw new Exception("准备交易日只核对规则覆盖，按证券消费时才构造规则");
        if (book.ResolveForFeeEstimate(Code, Time(Second, 9).UtcDateTime).CommissionPpm != 300
            || book.Resolve(Code, Time(Second, 9).AddMinutes(30).UtcDateTime).CommissionPpm != 300
            || book.Resolve(Code, Time(Second, 10).UtcDateTime).CommissionPpm != 900
            || book.ResolveForFeeEstimate(Code, Time(Third, 9).UtcDateTime).CommissionPpm != 1100)
            throw new Exception("冻结规则必须保留最近已可见的历史费率及日内切换");
        Reject(() => book.Resolve(Code, Time(Third, 10).UtcDateTime), "规则尚不可见或未覆盖");

        var overlap = Create(root, "frozen-spot-overlap",
            fixedRules.Append(intraday with { From = Second }).ToArray());
        Reject(() => overlap.ReadInstrument(Code, Second, Window(Second)), "rule_snapshot_missing_or_conflicting");
        // 修订在收盘后才公开，不影响当前窗口的已可见规则。
        var future = Create(root, "frozen-spot-future",
            fixedRules.Append(intraday with { From = Second, Visible = Time(Second, 16) }).ToArray());
        if (future.ReadInstrument(Code, Second, Window(Second)).Single().CommissionPpm != 300)
            throw new Exception("未来修订不应冲突或提前进入当前规则");

        var unsupported = Create(root, "frozen-spot-unsupported",
            fixedRules.Append(intraday with { Visible = null, Template = 8, Reason = "测试拒绝原因" }).ToArray());
        Reject(() => unsupported.ReadInstrument(Code, Second, Window(Second)), "rule_snapshot_unsupported:测试拒绝原因");
        var gap = Create(root, "frozen-spot-gap", fixedRules.Where(row => row.Kind != "trading_fee").ToArray());
        Reject(() => gap.ReadInstrument(Code, Second, Window(Second)), "rule_snapshot_missing_or_conflicting");
        var conflict = Create(root, "frozen-spot-conflict",
            fixedRules.Append(intraday with { Template = 9 }).ToArray());
        Reject(() => conflict.ReadInstrument(Code, Second, Window(Second)), "冻结规则参数冲突");
    }

    private static void VerifyDailyOverrides(string root)
    {
        var rules = Kinds.Select((kind, index) => new Row(kind, 1, First, Third, Time(First, 9), index))
            .Where(row => row.Kind != "price_limit").ToArray();
        var source = Create(root, "frozen-spot-daily", rules, withDaily: true);

        var first = source.ReadInstrument(Code, First, Window(First)).Single();
        var second = source.ReadInstrument(Code, Second, Window(Second)).Single();
        if (first.HighLimit != 11m || second.HighLimit != 22m
            || first.LowLimit != 9m || second.LowLimit != 18m
            || first.Parameters.GetProperty("reference_previous_close_units").GetInt64() != 1000
            || second.Parameters.GetProperty("reference_previous_close_units").GetInt64() != 2000
            || first.CommissionPpm != second.CommissionPpm)
            throw new Exception("共享模板必须逐日读取并保留不同的涨跌停、参考价和参数");
        Reject(() => second.RequireVisibleReference(Time(Second, 9).UtcDateTime), "参考价格在消费时尚不可见");
        second.RequireVisibleReference(Time(Second, 10).UtcDateTime);
        Reject(() => source.ReadInstrument(Code, Third, Window(Third)), "冻结规则参数冲突");
    }

    private static void WriteDailyPrices(string path)
    {
        var columns = new List<Column> { new Column<string>("instrument_id"),
            new Column<string>("asset_class"), new Column<string>("trading_date") };
        foreach (var section in new[] { "lifecycle", "prices", "suspension" })
        {
            columns.Add(new Column<string>(section + "_rule_id"));
            columns.Add(new Column<long?>(section + "_revision"));
            columns.Add(new Column<string>(section + "_status"));
            columns.Add(new Column<string>(section + "_available_at"));
            columns.Add(new Column<long?>(section + "_parameter_index"));
            columns.Add(new Column<string>(section + "_unsupported_reason"));
        }
        columns.Add(new Column<bool?>("lifecycle_is_st"));
        foreach (var name in new[] { "stock_board", "listing_phase", "trading_status" })
            columns.Add(new Column<string>("lifecycle_" + name));
        foreach (var name in new[] { "price_scale", "price_tick_units", "high_limit_units", "low_limit_units",
            "reference_previous_close_units", "reference_price_units", "price_limit_ratio_ppm",
            "price_limit_up_ratio_ppm", "price_limit_down_ratio_ppm" })
            columns.Add(new Column<long?>("prices_" + name));
        foreach (var name in new[] { "price_limit_mode", "reference_price_kind", "reference_price_available_at" })
            columns.Add(new Column<string>("prices_" + name));
        columns.Add(new Column<bool?>("suspension_paused"));

        using var file = new ParquetFileWriter(path, columns.ToArray());
        var dates = new[] { First, Second, Third };
        var scales = new long?[] { 2, 2, 3 };
        for (var i = 0; i < dates.Length; i++)
        {
            using var group = file.AppendRowGroup();
            Write(group, new[] { Code });
            Write(group, new[] { "cn_stock" });
            Write(group, new[] { dates[i].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) });
            foreach (var section in new[] { "lifecycle", "prices", "suspension" })
            {
                var prices = section == "prices";
                Write(group, new[] { prices ? "rule.cn_stock.price_limit.v1" : null });
                Write(group, new long?[] { prices ? 1 : null });
                Write(group, new[] { prices ? "supported" : null });
                Write(group, new[] { prices ? Time(dates[i], 9).ToString("O", CultureInfo.InvariantCulture) : null });
                Write(group, new long?[] { prices ? 10 : null });
                Write(group, new string[] { null });
            }
            Write(group, new bool?[] { null });
            for (var field = 0; field < 3; field++) Write(group, new string[] { null });
            var reference = (i + 1) * 1000L;
            foreach (var value in new long?[] { scales[i], 1, reference * 11 / 10, reference * 9 / 10, reference,
                null, 100000, null, null })
                Write(group, new[] { value });
            Write(group, new[] { "bounded" });
            Write(group, new string[] { null });
            Write(group, new[] { Time(dates[i], 10).ToString("O", CultureInfo.InvariantCulture) });
            Write(group, new bool?[] { null });
        }
        file.Close();
    }

    private static FrozenSpotRuleStore Create(string root, string name, Row[] input, bool withDaily = false)
    {
        var directory = Path.Combine(root, name);
        Directory.CreateDirectory(directory);
        var parametersPath = Path.Combine(directory, "parameters.parquet");
        using (var file = new ParquetFileWriter(parametersPath, new Column[] { new Column<string>("parameters") }))
        {
            using (var group = file.AppendRowGroup())
                Write(group, new[]
                {
                    """{"market_order_allowed":true}""",
                    """{"buy_min_quantity":100,"buy_quantity_step":100,"sell_min_quantity":100,"sell_quantity_step":100,"sell_remainder_allowed":true}""",
                    """{"price_limit_mode":"unbounded","market_protection_required":false,"price_scale":2,"precision_probe":9007199254740993}""",
                    """{"settlement_days":1}""",
                    """{"paused":false}""",
                    Fee(300), Fee(900), Fee(1100), "{}", """{"price_scale":3}""",
                    """{"price_scale":2,"market_protection_required":false,"price_limit_rounding":"half_up_to_quote_unit"}"""
                });
            file.Close();
        }
        var rulesPath = Path.Combine(directory, "rules.parquet");
        var columns = new Column[]
        {
            new Column<string>("rule_id"), new Column<long?>("revision"), new Column<string>("instrument_id"),
            new Column<string>("asset_class"), new Column<string>("status"), new Column<string>("effective_from"),
            new Column<string>("effective_to"), new Column<string>("available_at"),
            new Column<long?>("parameter_index"), new Column<string>("unsupported_reason")
        };
        using (var file = new ParquetFileWriter(rulesPath, columns))
        {
            foreach (var rows in input.OrderBy(row => row.Kind, StringComparer.Ordinal).ThenBy(row => row.Revision).Chunk(4))
            {
                using var group = file.AppendRowGroup();
                Write(group, rows.Select(row => $"rule.cn_stock.{row.Kind}.v1"));
                Write(group, rows.Select(row => (long?)row.Revision));
                Write(group, rows.Select(_ => Code));
                Write(group, rows.Select(_ => "cn_stock"));
                Write(group, rows.Select(row => row.Reason == null ? "supported" : "unsupported"));
                Write(group, rows.Select(row => row.From.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)));
                Write(group, rows.Select(row => row.To.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)));
                Write(group, rows.Select(row => row.Visible?.ToString("O", CultureInfo.InvariantCulture)));
                Write(group, rows.Select(row => (long?)row.Template));
                Write(group, rows.Select(row => row.Reason));
            }
            file.Close();
        }
        var source = new Dictionary<string, object>
        {
            ["rules_path"] = rulesPath,
            ["parameters_path"] = parametersPath,
            ["scope"] = new { name }
        };
        if (withDaily)
        {
            var dailyPath = Path.Combine(directory, "daily-reference.parquet");
            WriteDailyPrices(dailyPath);
            source.Add("daily_reference_path", dailyPath);
        }
        return new FrozenSpotRuleStore(JsonSerializer.SerializeToElement(source), new[] { Code, MissingCode }, "cn_stock");
    }

    private static void Write<T>(RowGroupWriter group, IEnumerable<T> values)
    {
        using var column = group.NextColumn().LogicalWriter<T>();
        column.WriteBatch(values.ToArray());
    }

    private static string Fee(int commission) => JsonSerializer.Serialize(new
    {
        commission_ppm = commission, min_commission_units = 500, sell_tax_ppm = 1000, transfer_fee_ppm = 10
    });

    private static void Reject(Action action, string reason)
    {
        try { action(); }
        catch (Exception error) when ((error is InvalidOperationException || error is InvalidDataException)
            && error.Message.Contains(reason, StringComparison.Ordinal)) { return; }
        throw new Exception($"未拒绝无效规则：{reason}");
    }

    private static DateTime Local(DateOnly day, int hour) => day.ToDateTime(new TimeOnly(hour, 0));
    private static DateTimeOffset Time(DateOnly day, int hour) => new(Local(day, hour), TimeSpan.FromHours(8));
    private static SpotExecutionWindow Window(DateOnly day, int start = 9, int end = 15) =>
        new(start == 9 ? Local(day, 9).AddMinutes(30) : Local(day, start), Local(day, end),
            Local(day, 9).AddMinutes(30), Local(day, 15));
}

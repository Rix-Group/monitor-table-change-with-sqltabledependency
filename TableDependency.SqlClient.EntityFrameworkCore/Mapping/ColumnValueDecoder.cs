using System;
using System.Globalization;
using System.Text;
using TableDependency.SqlClient.Extensions;

namespace TableDependency.SqlClient.EntityFrameworkCore.Mapping;

/// <summary>
/// Turns one column's notification body into a value of the given CLR type: the raw bytes for binary columns, otherwise the text the trigger wrote with <c>CONVERT(NVARCHAR(MAX), ...)</c>, parsed in <paramref name="culture"/>.
/// It depends on how the core trigger formats each column (style 121 for datetime and date, 3 for float, 2 for money, raw bytes for binary); keep it in step with <c>SqlTableDependency</c>'s column conversion.
/// </summary>
internal static class ColumnValueDecoder
{
    /// <summary>
    /// Decodes <paramref name="body"/> as <paramref name="type"/>; an empty or missing body is null.
    /// Throws <see cref="FormatException"/> when the text doesn't parse as that type, and <see cref="NotSupportedException"/> for a type it has no rule for.
    /// </summary>
    public static object? Decode(Type type, byte[]? body, Encoding encoding, CultureInfo culture)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentNullException.ThrowIfNull(encoding);
        ArgumentNullException.ThrowIfNull(culture);

        if (body?.Length is null or 0)
            return null;

        var target = Nullable.GetUnderlyingType(type) ?? type;

        if (target == typeof(byte[]))
            return body;

        var text = encoding.GetString(body);

        if (target == typeof(bool))
            return text.ToBoolean() ?? bool.Parse(text);

        if (target == typeof(char[]))
            return text.ToCharArray();

        if (target.IsEnum)
            return Enum.Parse(target, text);

        return Type.GetTypeCode(target) switch
        {
            TypeCode.Char => char.Parse(text),
            TypeCode.SByte => sbyte.Parse(text, culture),
            TypeCode.Byte => byte.Parse(text, culture),
            TypeCode.Int16 => short.Parse(text, culture),
            TypeCode.UInt16 => ushort.Parse(text, culture),
            TypeCode.Int32 => int.Parse(text, culture),
            TypeCode.UInt32 => uint.Parse(text, culture),
            TypeCode.Int64 => long.Parse(text, culture),
            TypeCode.UInt64 => ulong.Parse(text, culture),
            TypeCode.Single => float.Parse(text, NumberStyles.Float, culture),
            TypeCode.Double => double.Parse(text, NumberStyles.Float, culture),
            TypeCode.Decimal => decimal.Parse(text, NumberStyles.Float, culture),
            TypeCode.DateTime => DateTime.Parse(text, culture),
            TypeCode.String => text,
            _ => DecodeObject(target, text, culture)
        };
    }

    /// <summary>The structs SQL Server columns map to that have no <see cref="TypeCode"/> of their own.</summary>
    private static object DecodeObject(Type target, string text, CultureInfo culture)
    {
        if (target == typeof(Guid))
            return Guid.Parse(text);

        if (target == typeof(DateTimeOffset))
            return DateTimeOffset.Parse(text, culture);

        if (target == typeof(TimeSpan))
            return TimeSpan.Parse(text, culture);

        if (target == typeof(DateOnly))
            return DateOnly.FromDateTime(DateTime.Parse(text, culture));

        if (target == typeof(TimeOnly))
            return TimeOnly.FromTimeSpan(TimeSpan.Parse(text, culture));

        throw new NotSupportedException($"No rule decodes a column into {target.Name}.");
    }
}
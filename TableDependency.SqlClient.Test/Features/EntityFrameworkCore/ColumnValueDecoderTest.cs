using System.Globalization;
using System.Text;
using TableDependency.SqlClient.EntityFrameworkCore.Mapping;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// Decoding a column body as the trigger writes it (CONVERT to NVARCHAR, style 121 for datetime/date, 3 for float, 2 for money).
public sealed class ColumnValueDecoderTest
{
    public enum Shade
    {
        Light,
        Dark
    }

    private static object? Decode(Type type, string text, CultureInfo? culture = null)
        => ColumnValueDecoder.Decode(type, Encoding.Unicode.GetBytes(text), Encoding.Unicode, culture ?? CultureInfo.InvariantCulture);

    public static TheoryData<Type, string, object> Values() => new()
    {
        { typeof(int), "42", 42 },
        { typeof(int?), "-7", -7 },
        { typeof(long), "9000000000", 9000000000L },
        { typeof(short), "12", (short)12 },
        { typeof(byte), "255", (byte)255 },
        { typeof(sbyte), "-1", (sbyte)-1 },
        { typeof(ushort), "5", (ushort)5 },
        { typeof(uint), "5", 5U },
        { typeof(ulong), "5", 5UL },
        { typeof(bool), "1", true },
        { typeof(bool), "0", false },
        { typeof(bool), "True", true },
        { typeof(string), "text", "text" },
        { typeof(char), "x", 'x' },
        { typeof(decimal), "1234.5600", 1234.56m },
        { typeof(double), "1.5E+20", 1.5e20 },
        { typeof(float), "0.25", 0.25f },
        { typeof(Shade), "Dark", Shade.Dark },
        { typeof(DateTime), "2026-12-11 15:04:05.123", new DateTime(2026, 12, 11, 15, 4, 5, 123) },
        { typeof(DateOnly), "2026-12-11", new DateOnly(2026, 12, 11) },
        { typeof(TimeSpan), "15:04:05.1234567", new TimeSpan(0, 15, 4, 5) + TimeSpan.FromTicks(1234567) },
        { typeof(TimeOnly), "15:04:05", new TimeOnly(15, 4, 5) },
        { typeof(DateTimeOffset), "2026-12-11 15:04:05.0000000 +02:00", new DateTimeOffset(2026, 12, 11, 15, 4, 5, TimeSpan.FromHours(2)) }
    };

    [Theory]
    [MemberData(nameof(Values))]
    public void Decode_TextColumns_ParseAsTheirType(Type type, string text, object expected)
    {
        // ARRANGE
        var culture = CultureInfo.InvariantCulture;

        // ACT
        var value = Decode(type, text, culture);

        // ASSERT
        Assert.Equal(expected, value);
    }

    [Fact]
    public void Decode_GuidCharArrayAndBinary_KeepTheirValues()
    {
        // ARRANGE
        var guid = Guid.NewGuid();
        byte[] raw = [1, 2, 3];

        // ACT
        var parsedGuid = Decode(typeof(Guid), guid.ToString());
        var chars = Decode(typeof(char[]), "abc");
        var binary = ColumnValueDecoder.Decode(typeof(byte[]), raw, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal((guid, "abc", raw), (parsedGuid, new string((char[])chars!), (byte[])binary!));
    }

    [Fact]
    public void Decode_DecimalInTheGivenCulture_UsesItsSeparator()
    {
        // ARRANGE
        var german = CultureInfo.GetCultureInfo("de-DE");

        // ACT
        var value = Decode(typeof(decimal), "1,5", german);

        // ASSERT
        Assert.Equal(1.5m, value);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(new byte[0])]
    public void Decode_MissingOrEmptyBody_IsNull(byte[]? body)
    {
        // ARRANGE
        var type = typeof(int);

        // ACT
        var value = ColumnValueDecoder.Decode(type, body, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Null(value);
    }

    [Fact]
    public void Decode_TextThatDoesNotParse_ThrowsFormatException()
    {
        // ARRANGE
        var text = "not a number";

        // ACT
        var thrown = Record.Exception(() => Decode(typeof(int), text));

        // ASSERT
        Assert.IsType<FormatException>(thrown);
    }

    [Fact]
    public void Decode_TypeWithNoRule_ThrowsNotSupported()
    {
        // ARRANGE
        var type = typeof(Uri);

        // ACT
        var thrown = Record.Exception(() => Decode(type, "http://x"));

        // ASSERT
        Assert.Contains("Uri", Assert.IsType<NotSupportedException>(thrown).Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Decode_NullArguments_Throw()
    {
        // ARRANGE
        byte[] body = [1];

        // ACT
        var type = Assert.Throws<ArgumentNullException>(() => ColumnValueDecoder.Decode(null!, body, Encoding.Unicode, CultureInfo.InvariantCulture));
        var encoding = Assert.Throws<ArgumentNullException>(() => ColumnValueDecoder.Decode(typeof(int), body, null!, CultureInfo.InvariantCulture));
        var culture = Assert.Throws<ArgumentNullException>(() => ColumnValueDecoder.Decode(typeof(int), body, Encoding.Unicode, null!));

        // ASSERT
        Assert.Equal(("type", "encoding", "culture"), (type.ParamName, encoding.ParamName, culture.ParamName));
    }
}
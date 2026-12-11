#region License

// TableDependency, SqlTableDependency
// Copyright (c) 2015-2020 Christian Del Bianco. All rights reserved.
//
// Permission is hereby granted, free of charge, to any person
// obtaining a copy of this software and associated documentation
// files (the "Software"), to deal in the Software without
// restriction, including without limitation the rights to use,
// copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following
// conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES
// OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
// HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
// WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
// OTHER DEALINGS IN THE SOFTWARE.

#endregion

using System;
using System.Collections.Generic;
using System.Dynamic;
using System.Globalization;
using System.Linq;
using System.Text;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.Base.Messages;

namespace TableDependency.SqlClient.Base.EventArgs;

public sealed class ExpandoRecordChangedEventArgs(MessagesBag messagesBag, string server, string database, string sender, CultureInfo cultureInfo, bool includeOldEntity = false)
    : RecordChangedEventArgs<ExpandoObject>(messagesBag, null, server, database, sender, cultureInfo, includeOldEntity)
{
    private readonly bool _includeOldEntity = includeOldEntity;

    /// <summary>Each column's notification body as the trigger sent it, by column name: raw bytes for binary columns, otherwise text in <see cref="ValueEncoding"/>. Decode with <see cref="Utilities.ColumnValueDecoder"/>.</summary>
    public IReadOnlyDictionary<string, byte[]?> Columns => RawColumns(isOld: false);

    /// <summary>The old row's columns, as <see cref="Columns"/>: only for an update whose old row was identified, otherwise null (see <see cref="RecordChangedEventArgs{T}.OldEntity"/>).</summary>
    public IReadOnlyDictionary<string, byte[]?>? OldColumns => OldEntity is null || !_includeOldEntity ? null : RawColumns(isOld: true);

    /// <summary>The encoding the column bodies' text is in.</summary>
    public Encoding ValueEncoding => MessageEncoding;

    private Dictionary<string, byte[]?> RawColumns(bool isOld)
    {
        Dictionary<string, byte[]?> columns = new(StringComparer.OrdinalIgnoreCase);

        foreach (var message in _messagesBag?.Messages.Where(m => m.IsOldValue == isOld) ?? [])
            columns.TryAdd(message.Recipient, message.Body);

        return columns;
    }

    protected override ExpandoObject MaterializeEntity(List<Message> messages, IModelToTableMapper<ExpandoObject>? mapper)
    {
        var eo = new ExpandoObject();
        foreach (var message in messages)
            eo.TryAdd(message.Recipient, message.Body?.Length is null or 0 ? null : Convert.ToString(MessageEncoding.GetString(message.Body), CultureInfo));

        return eo;
    }
}
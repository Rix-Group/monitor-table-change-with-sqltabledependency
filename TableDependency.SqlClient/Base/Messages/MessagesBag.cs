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
using System.Text;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.Exceptions;

namespace TableDependency.SqlClient.Base.Messages;

public sealed class MessagesBag(Encoding encoding, IList<string> startMessagesSignature, string endMessageSignature, ICollection<string> processableMessages)
{
    private readonly string _endMessageSignature = endMessageSignature;
    private readonly ICollection<string> _processableMessages = processableMessages;
    private readonly IList<string> _startMessagesSignature = startMessagesSignature;
    private readonly string _columnMessagePrefix = endMessageSignature[..(endMessageSignature.LastIndexOf('/') + 1)];

    public Encoding Encoding { get; } = encoding;
    public ChangeType MessageType { get; private set; }
    public List<Message> Messages { get; } = [];
    public MessagesBagStatus Status { get; private set; } = MessagesBagStatus.Empty;

    // Read from the end message's body; null for a message sent by a trigger older than 11.0.4.
    public Guid? ChangeId { get; private set; }

    /// <summary>True when the trigger could not pair this change's old values with its row (a multi-row update that assigned a key column).</summary>
    public bool OldValuesUnpaired { get; private set; }
    public bool Ready => Status is MessagesBagStatus.Collecting;

    public void Reset()
        => Status = MessagesBagStatus.Empty;

    public MessagesBagStatus AddMessage(Message message)
    {
        if (_startMessagesSignature.Contains(message.MessageType))
        {
            if (Status != MessagesBagStatus.Empty)
                throw new MessageMisalignedException($"Received an StartMessege while current status is {Status}.");

            MessageType = GetMessageType(message.MessageType);
            ChangeId = null;
            OldValuesUnpaired = false;
            Messages.Clear();
            return Status = MessagesBagStatus.Collecting;
        }

        if (message.MessageType == _endMessageSignature)
        {
            if (Status is not MessagesBagStatus.Collecting)
                throw new MessageMisalignedException($"Received an EndMessege while current status is {Status}.");

            // 16 bytes of change id, then an optional flag byte; triggers deployed before the flag send only the id, which reads as paired.
            ChangeId = message.Body is { Length: >= 16 } body ? new Guid(body.AsSpan(0, 16)) : null;
            OldValuesUnpaired = message.Body is { Length: >= 17 } flagged && flagged[16] == 1;

            return Status = MessagesBagStatus.Ready;
        }

        if (Status is MessagesBagStatus.Ready)
            throw new MessageMisalignedException($"Received {message.MessageType} message while current status is {MessagesBagStatus.Ready}.");

        if (!_processableMessages.Contains(message.MessageType))
        {
            // A column the model no longer maps, queued under an earlier contract version before a deploy: skip it, the rest of the change still applies.
            if (IsColumnMessage(message.MessageType))
                return Status;
            throw new MessageMisalignedException($"Queue containing a message type not expected [{message.MessageType}].");
        }

        Messages.Add(message);

        return Status = MessagesBagStatus.Collecting;
    }

    private bool IsColumnMessage(string messageType)
    {
        if (!messageType.StartsWith(_columnMessagePrefix, StringComparison.Ordinal))
            return false;
        var rest = messageType[_columnMessagePrefix.Length..];
        return rest.Length > 0 && !rest.StartsWith("StartMessage", StringComparison.Ordinal) && !rest.StartsWith("EndMessage", StringComparison.Ordinal);
    }

    private static ChangeType GetMessageType(string rawMessageType)
    {
        var messageChunk = rawMessageType.Split('/');
        return Enum.TryParse<ChangeType>(messageChunk[2], true, out var changeType)
            ? changeType
            : ChangeType.None;
    }
}
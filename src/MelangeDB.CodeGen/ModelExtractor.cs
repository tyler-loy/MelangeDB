using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace MelangeDB.CodeGen;

/// <summary>Turns attributed symbols into equatable models, collecting structural diagnostics.</summary>
internal static partial class ModelExtractor
{
    public static TableModel? ExtractTable(GeneratorAttributeSyntaxContext context)
    {
        if (context.TargetSymbol is not INamedTypeSymbol type || context.Attributes.Length == 0)
            return null;

        var attribute = context.Attributes[0];
        var tableName = type.Name;
        var isPublic = false;
        var tier = "Hot";
        var residency = "Paged";
        var residencyDeclared = false;
        var placement = "Partitioned";
        string? declaredPlacement = null;
        string? shardBy = null;
        string? scheduled = null;
        var keepKeys = false;
        var conflate = false;
        foreach (var named in attribute.NamedArguments)
        {
            switch (named.Key)
            {
                case "Name":
                    tableName = named.Value.Value as string ?? tableName;
                    break;
                case "Public":
                    isPublic = named.Value.Value is true;
                    break;
                case "Tier":
                    tier = named.Value.Value is int t ? t switch { 1 => "HotWithRelationalBackplane", 2 => "Archive", _ => "Hot" } : "Hot";
                    break;
                case "Residency":
                    residency = named.Value.Value is int r ? r switch { 1 => "Resident", 2 => "Auto", _ => "Paged" } : "Paged";
                    residencyDeclared = true;
                    break;
                case "Placement":
                    placement = named.Value.Value is int p ? p switch { 1 => "Replicated", 2 => "Global", 3 => "Local", _ => "Partitioned" } : "Partitioned";
                    declaredPlacement = placement;
                    break;
                case "ShardBy":
                    shardBy = named.Value.Value as string;
                    break;
                case "Scheduled":
                    scheduled = named.Value.Value as string;
                    break;
                case "KeepKeys":
                    keepKeys = named.Value.Value is true;
                    break;
                case "Conflate":
                    conflate = named.Value.Value is true;
                    break;
            }
        }

        // A table declaring Scheduled holds timer rows: private, and always Local — which is
        // per-shard, because a shard node runs one engine per shard and timers are rows in that
        // engine's log. A conflicting declaration is an error below (MELANGE0022 for placement,
        // MELANGE0032 for Public), not a silent override.
        var typeLocation = LocationInfo.From(
            (context.TargetNode as StructDeclarationSyntax)?.Identifier.GetLocation() ?? context.TargetNode.GetLocation());
        var diagnostics = new List<DiagnosticInfo>();
        if (scheduled is not null)
        {
            if (declaredPlacement is not (null or "Local"))
            {
                diagnostics.Add(new DiagnosticInfo(
                    "MELANGE0022",
                    typeLocation,
                    new EquatableArray<string>([tableName, $"Placement.{declaredPlacement}"])));
            }

            if (isPublic)
                diagnostics.Add(new DiagnosticInfo("MELANGE0032", typeLocation, new EquatableArray<string>([tableName])));

            if (shardBy is not null)
            {
                diagnostics.Add(new DiagnosticInfo(
                    "MELANGE0022",
                    typeLocation,
                    new EquatableArray<string>([tableName, $"ShardBy = \"{shardBy}\""])));
            }

            isPublic = false;
            placement = "Local";
            shardBy = null;
        }

        // A key set is kept for an archive table's rows; no other table's rows live anywhere else.
        if (keepKeys && tier != "Archive")
        {
            diagnostics.Add(new DiagnosticInfo("MELANGE0027", typeLocation, new EquatableArray<string>([tableName, $"Tier = {tier}"])));
            keepKeys = false;
        }

        // An archive table lives only in Postgres: nothing of it is in the hot store, so anything
        // that would need it there — a subscription, a residency, timer rows, a copy on every
        // node — cannot be honoured, and saying so here beats a table that silently isn't.
        if (tier == "Archive")
        {
            if (isPublic)
                diagnostics.Add(new DiagnosticInfo("MELANGE0024", typeLocation, new EquatableArray<string>([tableName])));
            if (residencyDeclared)
            {
                diagnostics.Add(new DiagnosticInfo(
                    "MELANGE0026",
                    typeLocation,
                    new EquatableArray<string>([tableName, $"Residency.{residency}", "none of its rows are in the hot store, so there is no residency to declare"])));
            }

            if (scheduled is not null)
            {
                diagnostics.Add(new DiagnosticInfo(
                    "MELANGE0026",
                    typeLocation,
                    new EquatableArray<string>([tableName, "Scheduled", "the scheduler reads timer rows from the hot store, and an archive table has none there"])));
            }

            if (placement == "Replicated")
            {
                diagnostics.Add(new DiagnosticInfo(
                    "MELANGE0026",
                    typeLocation,
                    new EquatableArray<string>([tableName, "Placement.Replicated", "a replicated table is a copy held on every node, and an archive table is held on none"])));
            }
        }

        // Conflation changes only what subscribers receive (road-to-0.6 phase 37), so on a table
        // no client can subscribe to it does nothing. Harmless, so a warning, and the flag is
        // dropped rather than carried into a registration that would never use it.
        if (conflate && (!isPublic || tier == "Archive"))
        {
            var why = scheduled is not null
                ? "a Scheduled table, which is always private"
                : tier == "Archive" ? "an archive table, whose rows live only in Postgres" : "not Public";
            diagnostics.Add(new DiagnosticInfo("MELANGE0033", typeLocation, new EquatableArray<string>([tableName, why])));
            conflate = false;
        }

        var columns = new List<ColumnModel>();
        var enums = new List<EnumModel>();

        // Fields first, then read-write properties — matching the reflection path's
        // MetadataToken ordering, so both serializers agree on column order.
        foreach (var member in type.GetMembers())
        {
            if (member is IFieldSymbol { IsStatic: false, IsConst: false, DeclaredAccessibility: Accessibility.Public, IsImplicitlyDeclared: false } field)
                AddColumn(columns, diagnostics, enums, tableName, isPublic, tier, placement, field, field.Type, isProperty: false);
        }

        foreach (var member in type.GetMembers())
        {
            if (member is IPropertySymbol { IsStatic: false, DeclaredAccessibility: Accessibility.Public, GetMethod: not null, SetMethod: not null, IsIndexer: false } property)
                AddColumn(columns, diagnostics, enums, tableName, isPublic, tier, placement, property, property.Type, isProperty: true);
        }

        var primaryKeys = columns.Count(static c => c.IsPrimaryKey);
        if (primaryKeys != 1)
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0001",
                typeLocation,
                new EquatableArray<string>([tableName, primaryKeys.ToString()])));
        }

        if (shardBy is not null && columns.Any(c => c.IsPrimaryKey && c.Name == shardBy))
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0018",
                typeLocation,
                new EquatableArray<string>([tableName, shardBy])));
        }

        var scheduleAtColumns = columns.Count(static c => c.Kind == WireKind.ScheduleAt);
        if (scheduled is not null && scheduleAtColumns != 1)
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0016",
                typeLocation,
                new EquatableArray<string>([tableName, $"declares Scheduled and must declare exactly one ScheduleAt column; found {scheduleAtColumns}"])));
        }
        else if (scheduled is null && scheduleAtColumns > 0)
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0016",
                typeLocation,
                new EquatableArray<string>([tableName, "declares a ScheduleAt column, which is only valid on a table declaring Scheduled"])));
        }

        return new TableModel(
            TypeFqn: type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            TypeName: type.Name,
            SafeName: SafeName(type),
            TableName: tableName,
            Location: typeLocation,
            IsPublic: isPublic,
            Tier: tier,
            Residency: residency,
            Placement: placement,
            ShardBy: shardBy,
            Scheduled: scheduled,
            Columns: new EquatableArray<ColumnModel>([.. columns]),
            Diagnostics: new EquatableArray<DiagnosticInfo>([.. diagnostics]),
            Enums: new EquatableArray<EnumModel>([.. enums]),
            KeepKeys: keepKeys,
            Conflate: conflate);
    }

    public static ReducerModel? ExtractReducer(GeneratorAttributeSyntaxContext context)
    {
        if (context.TargetSymbol is not IMethodSymbol method || context.Attributes.Length == 0)
            return null;

        var attribute = context.Attributes[0];
        var kind = attribute.ConstructorArguments.Length > 0 && attribute.ConstructorArguments[0].Value is int k
            ? k switch { 1 => "ClientConnected", 2 => "ClientDisconnected", 3 => "Init", _ => "Standard" }
            : "Standard";
        var reducerName = method.Name;
        string? policyFqn = null;
        var declaredSite = "Auto";
        var isolation = "Serialized";
        foreach (var named in attribute.NamedArguments)
        {
            if (named.Key == "Name" && named.Value.Value is string explicitName)
                reducerName = explicitName;
            if (named.Key == "Policy" && named.Value.Value is INamedTypeSymbol policyType)
                policyFqn = Fqn(policyType);
            if (named.Key == "Site" && named.Value.Value is int site)
                declaredSite = site switch { 1 => "Hub", 2 => "Shard", _ => "Auto" };
            if (named.Key == "Isolation" && named.Value.Value is int isolationValue)
                isolation = isolationValue switch { 1 => "Snapshot", _ => "Serialized" };
        }

        var location = LocationInfo.From(
            (context.TargetNode as MethodDeclarationSyntax)?.Identifier.GetLocation() ?? context.TargetNode.GetLocation());
        var diagnostics = new List<DiagnosticInfo>();

        if (method.IsAsync)
            diagnostics.Add(new DiagnosticInfo("MELANGE0008", location, new EquatableArray<string>([reducerName])));
        else if (!method.ReturnsVoid)
            AddSignature(diagnostics, location, reducerName, $"returns {method.ReturnType.ToDisplayString()} instead of void");

        if (method.IsStatic)
            AddSignature(diagnostics, location, reducerName, "is static; reducers are instance methods on a DI-resolved class");
        if (method.IsGenericMethod)
            AddSignature(diagnostics, location, reducerName, "is generic");
        if (method.DeclaredAccessibility is not (Accessibility.Public or Accessibility.Internal))
            AddSignature(diagnostics, location, reducerName, "is not public or internal, so the generated dispatcher cannot call it");
        if (method.ContainingType is not { TypeKind: TypeKind.Class } containing || containing.IsGenericType || !IsAccessible(containing))
            AddSignature(diagnostics, location, reducerName, "must be declared on a non-generic, public-or-internal class");

        var parameters = new List<ParameterModel>();
        var enums = new List<EnumModel>();
        if (method.Parameters.Length == 0 || method.Parameters[0].Type.ToDisplayString() != "MelangeDB.ReducerContext")
        {
            AddSignature(diagnostics, location, reducerName, "must take ReducerContext as its first parameter");
        }
        else
        {
            var defaulted = false;
            for (var i = 1; i < method.Parameters.Length; i++)
            {
                var parameter = method.Parameters[i];
                if (parameter.RefKind != RefKind.None)
                {
                    AddSignature(diagnostics, location, reducerName, $"passes parameter '{parameter.Name}' by reference");
                    continue;
                }

                if (IsTableStruct(parameter.Type))
                {
                    // The scheduled-reducer shape: the timer row rides as the argument. Whether a
                    // table actually schedules this reducer is checked once tables and reducers
                    // meet in the combine step.
                    parameters.Add(new ParameterModel(
                        parameter.Name,
                        WireKind.None,
                        Fqn(parameter.Type),
                        IsEnum: false,
                        EnumUnderlyingFqn: string.Empty,
                        IsArray: false,
                        ElementKind: WireKind.None,
                        ElementClrFqn: string.Empty,
                        ElementIsEnum: false,
                        ElementEnumUnderlyingFqn: string.Empty,
                        IsTimerRow: true));
                    continue;
                }

                var model = ClassifyParameter(parameter);
                if (model is null)
                {
                    diagnostics.Add(new DiagnosticInfo(
                        "MELANGE0004",
                        LocationInfo.From(parameter.Locations.FirstOrDefault() ?? Location.None),
                        new EquatableArray<string>([reducerName, parameter.Name, parameter.Type.ToDisplayString()])));
                    continue;
                }

                // A default lets a caller leave the parameter off — the producers' rule, and what lets
                // an older client whose bindings predate the parameter keep calling (road-to-0.4
                // phase 28). Only trailing parameters can be left off a positional call.
                if (parameter.HasExplicitDefaultValue)
                {
                    var (literal, json) = DefaultValue(parameter);
                    model = model with { DefaultLiteral = literal, DefaultJson = json };
                    defaulted = true;
                }
                else if (defaulted)
                {
                    AddSignature(diagnostics, location, reducerName, $"has parameter '{parameter.Name}' with no default after one with a default");
                }

                if (model.IsEnum)
                    AddEnum(enums, parameter.Type);
                else if (model.ElementIsEnum && parameter.Type is IArrayTypeSymbol enumArray)
                    AddEnum(enums, enumArray.ElementType);
                parameters.Add(model);
            }
        }

        if (kind is "ClientConnected" or "ClientDisconnected" && parameters.Count > 0)
            AddSignature(diagnostics, location, reducerName, "is a lifecycle reducer, which takes only ReducerContext — the transport has no arguments to supply");
        if (kind is "Init" && parameters.Count > 0)
            AddSignature(diagnostics, location, reducerName, "is an init reducer, which takes only ReducerContext — a fresh engine opening has no arguments to supply");

        var (touched, opaque) = AnalyzeTableTouches(method, context.TargetNode as MethodDeclarationSyntax);
        return new ReducerModel(
            ContainingTypeFqn: method.ContainingType.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            MethodName: method.Name,
            ReducerName: reducerName,
            Kind: kind,
            PolicyFqn: policyFqn,
            Location: location,
            Parameters: new EquatableArray<ParameterModel>([.. parameters]),
            Diagnostics: new EquatableArray<DiagnosticInfo>([.. diagnostics]),
            DeclaredSite: declaredSite,
            TouchedTables: touched,
            OpaqueBody: opaque,
            Enums: new EquatableArray<EnumModel>([.. enums]),
            Isolation: isolation);
    }

    /// <summary>
    /// Members of <c>IDbView</c> whose non-generic use infers the row type from an argument —
    /// invisible to a syntactic walk, so a body using one is opaque to the site analysis.
    /// </summary>
    private static readonly string[] DbViewMembers =
        ["Insert", "Update", "Delete", "Find", "Scan", "Filter", "FilterRange", "Any", "Count", "First"];

    /// <summary>
    /// The purely syntactic half of execution-site resolution: which table names the body reaches
    /// through <c>ctx.Db</c>. Every use of the context parameter must be a plain
    /// <c>ctx.Member</c> access — the moment <c>ctx</c> or <c>ctx.Db</c> escapes into a helper,
    /// an alias, or an inferred-generic <c>IDbView</c> call, the body is opaque and the reducer
    /// resolves to the shard, where a misplaced Global read fails loudly rather than silently.
    /// </summary>
    private static (EquatableArray<string> Touched, bool Opaque) AnalyzeTableTouches(
        IMethodSymbol method,
        MethodDeclarationSyntax? declaration)
    {
        if (method.Parameters.Length == 0 || declaration is null)
            return (new EquatableArray<string>([]), true);
        SyntaxNode? body = (SyntaxNode?)declaration.Body ?? declaration.ExpressionBody;
        if (body is null)
            return (new EquatableArray<string>([]), true);

        var contextName = method.Parameters[0].Name;
        var touched = new SortedSet<string>(StringComparer.Ordinal);
        var opaque = false;
        foreach (var identifier in body.DescendantNodes().OfType<IdentifierNameSyntax>())
        {
            if (identifier.Identifier.Text != contextName)
                continue;
            if (identifier.Parent is not MemberAccessExpressionSyntax contextAccess
                || contextAccess.Expression != identifier)
            {
                opaque = true;
                continue;
            }

            if (contextAccess.Name.Identifier.Text != "Db")
                continue;
            if (contextAccess.Parent is not MemberAccessExpressionSyntax dbAccess || dbAccess.Expression != contextAccess)
            {
                opaque = true;
                continue;
            }

            if (dbAccess.Name is GenericNameSyntax generic)
            {
                if (generic.TypeArgumentList.Arguments.Count == 1
                    && RightmostIdentifier(generic.TypeArgumentList.Arguments[0]) is { } rowName)
                {
                    touched.Add(rowName);
                }
                else
                {
                    opaque = true;
                }
            }
            else if (DbViewMembers.Contains(dbAccess.Name.Identifier.Text, StringComparer.Ordinal))
            {
                opaque = true;
            }
            else
            {
                // A generated typed accessor: the property is named after the table struct.
                touched.Add(dbAccess.Name.Identifier.Text);
            }
        }

        return (new EquatableArray<string>([.. touched]), opaque);
    }

    private static string? RightmostIdentifier(TypeSyntax type) => type switch
    {
        IdentifierNameSyntax identifier => identifier.Identifier.Text,
        QualifiedNameSyntax qualified => qualified.Right.Identifier.Text,
        _ => null,
    };

    internal static (WireKind Kind, bool IsEnum, string EnumUnderlyingFqn) Classify(ITypeSymbol type)
    {
        if (type.TypeKind == TypeKind.Enum && type is INamedTypeSymbol { EnumUnderlyingType: { } underlying })
            return (FromSpecialType(underlying.SpecialType), true, Fqn(underlying));
        if (type is IArrayTypeSymbol { Rank: 1, ElementType.SpecialType: SpecialType.System_Byte })
            return (WireKind.Bytes, false, string.Empty);
        var byName = type.ToDisplayString() switch
        {
            "MelangeDB.Identity" => WireKind.Identity,
            "MelangeDB.Timestamp" => WireKind.Timestamp,
            "MelangeDB.ScheduleAt" => WireKind.ScheduleAt,
            _ => WireKind.None,
        };
        return byName != WireKind.None
            ? (byName, false, string.Empty)
            : (FromSpecialType(type.SpecialType), false, string.Empty);
    }

    private static WireKind FromSpecialType(SpecialType type) => type switch
    {
        SpecialType.System_Boolean => WireKind.Bool,
        SpecialType.System_SByte => WireKind.Int8,
        SpecialType.System_Byte => WireKind.UInt8,
        SpecialType.System_Int16 => WireKind.Int16,
        SpecialType.System_UInt16 => WireKind.UInt16,
        SpecialType.System_Int32 => WireKind.Int32,
        SpecialType.System_UInt32 => WireKind.UInt32,
        SpecialType.System_Int64 => WireKind.Int64,
        SpecialType.System_UInt64 => WireKind.UInt64,
        SpecialType.System_Single => WireKind.Float32,
        SpecialType.System_Double => WireKind.Float64,
        SpecialType.System_String => WireKind.String,
        _ => WireKind.None,
    };

    private static void AddColumn(
        List<ColumnModel> columns,
        List<DiagnosticInfo> diagnostics,
        List<EnumModel> enums,
        string tableName,
        bool isPublic,
        string tier,
        string placement,
        ISymbol member,
        ITypeSymbol memberType,
        bool isProperty)
    {
        var location = LocationInfo.From(member.Locations.FirstOrDefault() ?? Location.None);
        var (kind, isEnum, _) = Classify(memberType);
        if (isEnum)
            AddEnum(enums, memberType);
        var isPrimaryKey = HasAttribute(member, "PrimaryKeyAttribute");
        var isAutoInc = HasAttribute(member, "AutoIncAttribute");
        var isUnique = HasAttribute(member, "UniqueAttribute");
        var isIndexed = HasAttribute(member, "IndexAttribute");
        var isServerOnly = HasAttribute(member, "ServerOnlyAttribute");

        if (kind == WireKind.None)
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0011",
                location,
                new EquatableArray<string>([tableName, member.Name, memberType.ToDisplayString()])));
            return;
        }

        var column = new ColumnModel(member.Name, kind, Fqn(memberType), isEnum, isPrimaryKey, isAutoInc, isUnique, isIndexed, isServerOnly, isProperty);
        columns.Add(column);

        if (isAutoInc && kind is not (WireKind.Int64 or WireKind.UInt64))
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0002",
                location,
                new EquatableArray<string>([tableName, member.Name, memberType.ToDisplayString()])));
        }

        if ((isPrimaryKey || isUnique || isIndexed) && !column.IsKeyEncodable)
        {
            diagnostics.Add(new DiagnosticInfo(
                "MELANGE0012",
                location,
                new EquatableArray<string>([tableName, member.Name, memberType.ToDisplayString()])));
        }

        if (isUnique && tier == "Archive")
            diagnostics.Add(new DiagnosticInfo("MELANGE0025", location, new EquatableArray<string>([tableName, member.Name])));
        else if (isUnique && placement == "Partitioned")
            diagnostics.Add(new DiagnosticInfo("MELANGE0003", location, new EquatableArray<string>([tableName, member.Name])));

        if (isServerOnly && !isPublic)
            diagnostics.Add(new DiagnosticInfo("MELANGE0007", location, new EquatableArray<string>([tableName, member.Name])));
    }

    private static ParameterModel? ClassifyParameter(IParameterSymbol parameter)
    {
        if (parameter.Type is IArrayTypeSymbol { Rank: 1 } array && array.ElementType.SpecialType != SpecialType.System_Byte)
        {
            var (elementKind, elementIsEnum, elementUnderlying) = Classify(array.ElementType);
            if (elementKind is WireKind.None or WireKind.ScheduleAt || array.ElementType is IArrayTypeSymbol)
                return null;
            return new ParameterModel(
                parameter.Name,
                WireKind.None,
                Fqn(parameter.Type),
                IsEnum: false,
                EnumUnderlyingFqn: string.Empty,
                IsArray: true,
                ElementKind: elementKind,
                ElementClrFqn: Fqn(array.ElementType),
                ElementIsEnum: elementIsEnum,
                ElementEnumUnderlyingFqn: elementUnderlying);
        }

        var (kind, isEnum, underlying) = Classify(parameter.Type);
        if (kind is WireKind.None or WireKind.ScheduleAt)
            return null;
        return new ParameterModel(
            parameter.Name,
            kind,
            Fqn(parameter.Type),
            isEnum,
            underlying,
            IsArray: false,
            ElementKind: WireKind.None,
            ElementClrFqn: string.Empty,
            ElementIsEnum: false,
            ElementEnumUnderlyingFqn: string.Empty);
    }

    /// <summary>
    /// Captures an enum's full definition — name, underlying kind, members — so the schema
    /// manifest can carry it to client compilations that never see the declaring assembly.
    /// Deduplicated by fully qualified name within one table or reducer.
    /// </summary>
    private static void AddEnum(List<EnumModel> enums, ITypeSymbol type)
    {
        var fqn = Fqn(type);
        if (enums.Any(e => e.Fqn == fqn))
            return;
        var (underlying, _, _) = type is INamedTypeSymbol { EnumUnderlyingType: { } underlyingType }
            ? Classify(underlyingType)
            : (WireKind.Int32, false, string.Empty);
        var members = new List<EnumMemberModel>();
        foreach (var member in type.GetMembers())
        {
            if (member is IFieldSymbol { HasConstantValue: true } field)
            {
                members.Add(new EnumMemberModel(
                    field.Name,
                    string.Format(System.Globalization.CultureInfo.InvariantCulture, "{0}", field.ConstantValue)));
            }
        }

        enums.Add(new EnumModel(type.Name, fqn, underlying, new EquatableArray<EnumMemberModel>([.. members])));
    }

    private static void AddSignature(List<DiagnosticInfo> diagnostics, LocationInfo location, string reducerName, string reason) =>
        diagnostics.Add(new DiagnosticInfo("MELANGE0009", location, new EquatableArray<string>([reducerName, reason])));

    private static bool IsAccessible(INamedTypeSymbol type) =>
        type.DeclaredAccessibility is Accessibility.Public or Accessibility.Internal
        && (type.ContainingType is null || IsAccessible(type.ContainingType));

    private static bool HasAttribute(ISymbol member, string attributeName) =>
        member.GetAttributes().Any(a =>
            a.AttributeClass is { Name: var name, ContainingNamespace.Name: "MelangeDB" } && name == attributeName);

    private static bool IsTableStruct(ITypeSymbol type) =>
        type.TypeKind == TypeKind.Struct && HasAttribute(type, "TableAttribute");

    private static string Fqn(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    private static string SafeName(INamedTypeSymbol type)
    {
        var display = type.ToDisplayString();
        var safe = new char[display.Length];
        for (var i = 0; i < display.Length; i++)
        {
            var c = display[i];
            safe[i] = char.IsLetterOrDigit(c) ? c : '_';
        }

        return new string(safe);
    }
}

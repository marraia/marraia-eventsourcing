namespace Marraia.EventSourcing.PersonalData;

/// <summary>
/// Campo com dado pessoal (LGPD). Será gravado criptografado com a chave do titular
/// (<see cref="DataSubjectAttribute"/>) e ficará ilegível quando o titular for esquecido.
/// </summary>
/// <remarks>Fase 0/MVP: o atributo e o formato gravado já existem; a criptografia chega na v1.</remarks>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Parameter, Inherited = false)]
public sealed class PersonalDataAttribute : Attribute;

/// <summary>Campo que identifica o titular dos dados pessoais do evento.</summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Parameter, Inherited = false)]
public sealed class DataSubjectAttribute : Attribute;

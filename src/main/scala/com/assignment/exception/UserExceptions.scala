package com.assignment.exception

/**
 *
 * enables user exception handling
 *
 * @param exceptionMessage: Exception Stack Trace with Custom Exception text
 * @param cause: If the exception must be throwable or not
 *
 */
class UserExceptions(exceptionMessage: String, cause: Throwable) extends Exception(exceptionMessage, cause) {
  def this(exceptionMessage: String) = this(exceptionMessage, None.orNull)
}


/**
 *
 * @param message Exception Message to be published when sequence Builder job fails
 */
case class IllegalArgumentException(message: String)
  extends UserExceptions(message)


/**
 *
 * @param message Lock file already exists at path
 */
case class LockFileAlreadyExistsException(message: String)
  extends UserExceptions(message)



/**
 *
 * @param message Exception Message to be published when Table is not found
 */
case class TableNotFoundException(message: String)
  extends UserExceptions(message)


/**
 *
 * @param message Exception When Config file not has requied data
 */
case class ConfigException(message: String)
  extends UserExceptions(message)



/**
 *
 * @param message Exception Message to be published when Directory is not found
 */
//If Directory is not found
case class pathNotFoundException(message: String)
  extends UserExceptions(message)






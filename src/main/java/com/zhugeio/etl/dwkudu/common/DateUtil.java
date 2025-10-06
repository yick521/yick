package com.zhugeio.etl.dwkudu.common;


import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.Date;

public class DateUtil {

	public final static long TIME_YEAR_MILLISECOND = 1000 * 60 * 60 * 24 * 365;

	public final static long TIME_DAY_MILLISECOND = 1000 * 60 * 60 * 24;

	public final static long TIME_HOUR_MILLISECOND = 1000 * 60 * 60;

	public final static long TIME_MINUTE_MILLISECOND = 1000 * 60;

	public final static long TIME_SECONDS_MILLISECOND = 1000;

	/**
	 * 转换
	 * 
	 * @param format
	 * @param source
	 * @return
	 */
	public static Date parse(String format, String source) {
		try {
			return new SimpleDateFormat(format).parse(source);
		} catch (ParseException e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * 格式化
	 * 
	 * @param format
	 * @param date
	 * @return
	 */
	public static String format(String format, Date date) {
		return new SimpleDateFormat(format).format(date);
	}

	/**
	 * 得到两个时间毫秒的差的绝对值
	 * 
	 * @param first
	 * @param second
	 * @return
	 */
	public static long millsDifferences(Date first, Date second) {
		return Math.abs(first.getTime() - second.getTime());
	}

	/**
	 * 得到两个时间day的差的绝对值,上取整
	 * 
	 * @param first
	 * @param second
	 * @return
	 */
	public static int daysDifferencesCeil(Date first, Date second) {
		double millsDifference = millsDifferences(first, second);
		return (int) Math.ceil(millsDifference / TIME_DAY_MILLISECOND);
	}

	/**
	 * 得到两个时间day的差的绝对值,上取整
	 * 
	 * @param first
	 * @param now
	 * @return
	 */
	public static int getAge(Date first, Date now) {
		Calendar calendarFirst = Calendar.getInstance();
		calendarFirst.setTime(first);

		Calendar calendarSecond = Calendar.getInstance();
		calendarSecond.setTime(now);

		int yearDifference = calendarSecond.get(Calendar.YEAR) - calendarFirst.get(Calendar.YEAR);
		if (yearDifference < 0) {
			throw new RuntimeException("age error:" + first.toString());
		} else {
			Calendar calendarFirstNow = Calendar.getInstance();
			calendarFirstNow.setTime(calendarFirst.getTime());
			calendarFirstNow.add(Calendar.YEAR, yearDifference);

			if (calendarFirstNow.after(calendarSecond)) {
				return yearDifference;
			} else {
				return yearDifference + 1;
			}
		}
	}

	/**
	 * 得到一天开始 public static void main(String[] args) {
	 * System.out.println(DateTimeUtil.format(getOneDayBegin(new Date()),
	 * "yyyy-MM-dd HH:mm:ss SSS")); }
	 * 
	 * @param date
	 * @return
	 */
	public static Date getOneDayBegin(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		calendar.set(Calendar.HOUR_OF_DAY, 0);
		calendar.set(Calendar.MINUTE, 0);
		calendar.set(Calendar.SECOND, 0);
		calendar.set(Calendar.MILLISECOND, 0);
		return calendar.getTime();
	}

	/**
	 * 得到一天结束 public static void main(String[] args) {
	 * System.out.println(DateTimeUtil.format(getOneDayBegin(new Date()),
	 * "yyyy-MM-dd HH:mm:ss SSS")); }
	 * 
	 * @param date
	 * @return
	 */
	public static Date getOneDayEnd(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		calendar.set(Calendar.HOUR_OF_DAY, 23);
		calendar.set(Calendar.MINUTE, 59);
		calendar.set(Calendar.SECOND, 59);
		calendar.set(Calendar.MILLISECOND, 999);
		return calendar.getTime();
	}

	/**
	 * 对日期进行修改
	 * 
	 * @param orgin
	 *            原始日期
	 * @param amount
	 *            数量，正数表示增加，负数表示减少
	 * @param calendarUnit
	 * @return 新的日期
	 */
	public static Date add(Date orgin, int amount, int calendarUnit) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(orgin);
		calendar.add(calendarUnit, amount);
		return calendar.getTime();
	}

	/**
	 * 是否是同一天
	 * 
	 * @param a
	 * @param b
	 * @return
	 */
	public static boolean isSameDay(Date a, Date b) {
		return DateUtil.format("yyyyMMdd", a).equals(DateUtil.format("yyyyMMdd", b));
	}

	public static Date max(Date date1, Date date2) {
		return date1.after(date2) ? date1 : date2;
	}

	public static Date min(Date date1, Date date2) {
		return date1.after(date2) ? date2 : date1;
	}

	public static int getDayId(Date date) {
		return Integer.parseInt(DateUtil.format("yyyyMMdd", date));
	}

	public static Date dayIdAdd(int dayId, int add, int unit) {
		Date date = DateUtil.parse("yyyyMMdd", String.valueOf(dayId));
		return DateUtil.add(date, add, unit);
	}

	/**
	 * 
	 * public static void main(String[] args) { Date begin = new Date(); String
	 * format = "{now} : [{weekBegin},{weekEnd}]"; for (int i = 0; i < 14; i++)
	 * { Date temp = DateUtil.add(begin, i, Calendar.DAY_OF_MONTH); Date
	 * weekBegin = getOneWeekBegin(temp); Date weekEnd = getOneWeekEnd(temp);
	 * Map<String, Object> map = new HashMap<>(); map.put("now",
	 * DateUtil.format("yyyy-MM-dd", temp)); map.put("weekBegin",
	 * DateUtil.format("yyyy-MM-dd", weekBegin)); map.put("weekEnd",
	 * DateUtil.format("yyyy-MM-dd", weekEnd));
	 * 
	 * String result = MapFormatUtil.format(format, map);
	 * System.out.println(result); } }
	 * 
	 * @param date
	 * @return
	 */

	public static Date getOneWeekBegin(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);

		int week = calendar.get(Calendar.DAY_OF_WEEK);
		if (week == 1) {
			calendar.add(Calendar.DAY_OF_MONTH, -6);
			return calendar.getTime();
		} else {
			calendar.add(Calendar.DAY_OF_MONTH, -(week - 2));
			return calendar.getTime();
		}
	}

	public static Date getOneWeekEnd(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);

		int week = calendar.get(Calendar.DAY_OF_WEEK);
		if (week == 1) {
			return calendar.getTime();
		} else {
			calendar.add(Calendar.DAY_OF_MONTH, 8 - week);
			return calendar.getTime();
		}
	}

	public static Date getOneMonthBegin(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);

		int dayOfMonth = calendar.get(Calendar.DAY_OF_MONTH);
		calendar.add(Calendar.DAY_OF_MONTH, -(dayOfMonth - 1));
		return calendar.getTime();

	}

	public static Date getOneMonthEnd(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		calendar.add(Calendar.MONTH, 1);
		calendar.set(Calendar.DAY_OF_MONTH, 1);
		calendar.add(Calendar.DATE, -1);
		return calendar.getTime();
	}

	public static void main(String[] args) {
		Date begin = new Date();
	}

	public static Date dayIdToDate(int dayId) {
		return DateUtil.parse("yyyyMMdd", String.valueOf(dayId));
	}

	public static int dateStrToDatId(String dateStr) {
		return Integer.parseInt(DateUtil.format("yyyyMMdd", DateUtil.parse("yyyy-MM-dd", dateStr)));
	}

	public static boolean isTheDayEndOfMonth(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		calendar.add(Calendar.DAY_OF_MONTH, 1);
		return 1 == calendar.get(Calendar.DAY_OF_MONTH);
	}

	public static boolean isTheDayEndOfWeek(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		return Calendar.SUNDAY == calendar.get(Calendar.DAY_OF_WEEK);
	}

	public static int getChineseWeekDay(Date date) {
		Calendar calendar = Calendar.getInstance();
		calendar.setTime(date);
		if (calendar.get(Calendar.DAY_OF_WEEK) == Calendar.SUNDAY) {
			return 7;
		} else {
			return calendar.get(Calendar.DAY_OF_WEEK) - 1;
		}
	}

	public static Date getLastSunday(Date date) {
		int chineseWeek = getChineseWeekDay(date);
		if (chineseWeek == 7) {
			return date;
		} else {
			return DateUtil.add(date, -chineseWeek, Calendar.DAY_OF_MONTH);
		}
	}
}
